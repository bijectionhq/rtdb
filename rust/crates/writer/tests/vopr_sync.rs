//! Single-task simulation at the writer's decision, live-index and record replay boundary.
//! The journal holds encoded transaction records since the last immutable head checkpoint.
use std::{cmp::Reverse, sync::Arc, time::Instant};

use rtdb_blob::memory::MemoryBlobStore;
use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{Admission, publish::ForkEdge};
use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
use rtdb_fold_core::temporal::{HistoryResolver, basis::Basis};
use rtdb_fold_persisted::{catalog::PageCache, history::DbHead, persisted::prefetch};
use rtdb_format::event::StoredOperation;
use rtdb_history::Entry;
use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
use rtdb_tx::{
    decide::{DecisionContext, Dispatched, WriteContext, dispatch_request, read_keys},
    request::Request,
    system_time::TimeReq,
    transact::{
        Cell, Effects, EntryBatch, Frame, GrantedTime, GuardedWrite, HeadState, Row, RowEffect,
        TransactState, TransactionRecord, Window,
    },
    transaction_api::settlement::Outcome,
};
use rtdb_unit_store::{cache::BufferPool, memory::units_of, unit_store::UnitStore};
use rtdb_value::schema::Schema;
use rtdb_value::{
    coord::{DatabaseId, Lsn, SpaceId, Version},
    error::Result,
    id::{EntityId, Iid, TableRef},
    ordered::StructFields,
    retry_identity::RetryIdentity,
    time::{Interval, TemporalBounds},
    timestamp::Timestamp,
    value::Value,
};
use sha2::{Digest, Sha256};

const KEYS: usize = 8;
const VALID: usize = 16;
type Image = [[Option<i64>; VALID]; KEYS];

struct SplitMix64(u64);
impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn pick(&mut self, n: usize) -> usize {
        self.next() as usize % n
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Coverage {
    writes: usize,
    updates: usize,
    retractions: usize,
    current: usize,
    historical: usize,
    scans: usize,
    branches: usize,
    erasures: usize,
    merges: usize,
    masked_puts: usize,
    replays: usize,
}

struct NoClaims;
impl ClaimVerifier for NoClaims {
    fn verify(&self, _: &Claim) -> Result<ClaimEvidence> {
        unreachable!("unguarded writes")
    }
}

struct Media {
    store: Arc<UnitStore>,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    table: TableRef,
    iids: [Iid; KEYS],
}
impl Media {
    fn new(driver: &DeterministicEffects) -> Self {
        let effects = driver.effects();
        let keys = rtdb_keys::memory::memory_keyrings_on(
            Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
            &effects,
        )
        .unwrap();
        let store = Arc::new(units_of(&MemoryBlobStore::new("vopr"), keys));
        let table = TableRef::new("public", "items");
        let lineage = rtdb_keys::memory::lineage_keys();
        let iids = std::array::from_fn(|i| lineage.table(&table).of(&EntityId::Integer(i as i64)));
        Self {
            buffers: Arc::new(BufferPool::new(store.clone(), 4 << 20, effects.monotonic().clone())),
            store,
            memory: MemoryBudget::new(128 << 20),
            table,
            iids,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Edit {
    Put(i64),
    Delete,
    Erase,
}

struct Branch {
    state: TransactState,
    checkpoint: HeadState,
    journal: Vec<(u64, Vec<u8>)>,
    // Independent dense truth table at each committed cut, including inherited cuts.
    truth: Vec<(Timestamp, Image)>,
}

impl Branch {
    fn new(head: HeadState, truth: Vec<(Timestamp, Image)>, media: &Media) -> Self {
        Self {
            state: TransactState::new(head.clone(), media.memory.clone()),
            checkpoint: head,
            journal: Vec::new(),
            truth,
        }
    }

    fn fork(&self, child: u8, media: &Media) -> Self {
        let head = self.state.head();
        let parent = self.state.cut().basis;
        let at = parent.position();
        let edge =
            ForkEdge { predecessor: head.catalog().database_id(), through: Lsn(at), evidence: [child; 32] };
        let meta = DbHead::fork_child(
            &head.meta,
            parent.database_id(),
            [child; 16],
            at,
            None,
            edge,
            Default::default(),
        )
        .unwrap();
        let catalog =
            head.catalog().reincarnate(SpaceId::catalog(DatabaseId([child; 16])), Version(at)).unwrap();
        let inherited = head.seal_live().with_catalog(Arc::new(catalog)).with_meta(Arc::new(meta));
        Self::new(inherited, self.truth.clone(), media)
    }

    fn replay(&mut self, media: &Media) {
        let mut recovered = TransactState::new(self.checkpoint.clone(), media.memory.clone());
        for (pos, bytes) in &self.journal {
            let entry = Entry::try_decode(bytes).unwrap();
            let Some(EntryBatch::Application(tx)) =
                EntryBatch::read(&entry, recovered.record_facts()).unwrap()
            else {
                panic!("missing application batch at {pos}")
            };
            let record = TransactionRecord::Tx(tx);
            let receipt = recovered.apply(*pos, record).unwrap().unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
        }
        assert_eq!(recovered.cut(), self.state.cut());
        self.checkpoint = recovered.head().clone();
        self.journal.clear();
        self.state = recovered;
    }

    fn merge(&mut self, media: &Media, coverage: &mut Coverage) {
        let merged = self.state.head().seal_live_merged().unwrap();
        let live = merged.live();
        let frozen = live.freeze(live.latest_completed_tx().unwrap()).unwrap();
        let masked = frozen.masking_own_erases(&media.memory).unwrap();
        let before = frozen.tables().find(|(t, _)| *t == &media.table).unwrap().1;
        let after = masked.tables().find(|(t, _)| *t == &media.table).unwrap().1;
        assert_eq!(before.row_count(), after.row_count());
        for i in 0..before.row_count() {
            let header = before.header(i).unwrap();
            if header.op != rtdb_value::time::EventOp::Put {
                continue;
            }
            let key = media.iids.iter().position(|iid| *iid == header.iid).unwrap();
            let cut = self.truth.binary_search_by_key(&header.system_from, |(t, _)| *t).unwrap();
            let event = after.row(i).unwrap().event().unwrap();
            if self.truth[cut].1[key][header.valid_time.lower().0 as usize].is_none() {
                assert!(!matches!(event.operation, StoredOperation::Put(_)));
                coverage.masked_puts += 1;
            } else {
                assert_eq!(event, before.row(i).unwrap().event().unwrap());
            }
        }
        self.state.rebase(merged.clone()).unwrap();
        self.checkpoint = merged;
        self.journal.clear();
    }

    async fn commit(
        &mut self,
        media: &Media,
        step: usize,
        key: usize,
        span: std::ops::Range<usize>,
        edit: Edit,
        coverage: &mut Coverage,
    ) {
        let table = media.table.clone();
        let id = EntityId::Integer(key as i64);
        let valid = Some(Interval::from_micros(span.start as i64, span.end as i64).unwrap().into());
        let effect = match edit {
            Edit::Put(v) => RowEffect::Put {
                table,
                rows: vec![Row {
                    id,
                    valid,
                    cells: StructFields::from([("v".into(), Cell::Value(Value::I64(v)))]),
                }],
                if_absent: false,
            },
            Edit::Delete => RowEffect::Delete { table, ids: vec![id], valid },
            Edit::Erase => RowEffect::Erase { table, ids: vec![id], permit_digest: None },
        };
        let req = Request::Write(Box::new(GuardedWrite {
            key: RetryIdentity::perpetual((step as u128 + 1).to_le_bytes()).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            then: Effects::rows(vec![effect]),
            otherwise: Effects::default(),
            requires: vec![],
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: None,
            write_admission: None,
            anchor: Default::default(),
        }));
        let pos = self.state.cut().basis.position() + 1;
        let now = Timestamp(100 + step as i64);
        let frame = Frame::at(Version(pos))
            .granted(GrantedTime { predecessor: self.state.cut().predecessor_time(), request: TimeReq::Observed(now.0), lead: None })
            .with_census_moment(now)
            .with_witnessed_upper(now);
        let mut ctx = DecisionContext::for_write(frame, now, WriteContext::new(&[], &NoClaims, None));
        ctx.write.adapter_receipt_retention = self.state.adapter_receipt_retention();
        ctx.write.legal_erasure_bound = self.state.legal_erasure_bound();
        let head = self.state.head();
        let keys = read_keys(head, &req, None).unwrap();
        let mut admission = Admission::read(&media.memory).unwrap();
        let reads = prefetch(head, &media.buffers, &keys, head.cut(), &mut admission).await.unwrap();
        let Dispatched::Decided(prepared, staged) =
            dispatch_request(head, &media.memory, &reads, &req, ctx, self.state.record_facts()).unwrap()
        else {
            panic!("undecided {edit:?} at {step}")
        };
        self.journal.push((pos, prepared.entry().unwrap().encode().unwrap()));
        let TransactionRecord::Tx(tx) = prepared.record();
        let receipt = self.state.adopt_staged(tx, &staged, prepared.meta().clone(), prepared.cut()).unwrap();
        assert_eq!(receipt.outcome, Outcome::Then, "{edit:?} at {step}");
        assert_eq!(self.state.cut().system_time, now);
        let mut image = self.truth.last().unwrap().1;
        match edit {
            Edit::Put(v) => {
                if image[key][span.clone()].iter().any(Option::is_some) {
                    coverage.updates += 1;
                } else {
                    coverage.writes += 1;
                }
                image[key][span].fill(Some(v));
            }
            Edit::Delete => {
                coverage.retractions += 1;
                image[key][span].fill(None);
            }
            Edit::Erase => {
                coverage.erasures += 1;
                for (_, past) in &mut self.truth {
                    past[key].fill(None);
                }
                image[key].fill(None);
            }
        }
        self.truth.push((now, image));
    }

    fn check(
        &self,
        media: &Media,
        cuts: std::ops::Range<usize>,
        point: Option<(usize, usize)>,
        seed: u64,
        step: usize,
    ) -> Vec<Image> {
        let expected = &self.truth[cuts];
        let cut = expected.last().unwrap().0;
        let seen = self.truth.last().unwrap().0;
        let system_time = Interval::new(expected[0].0, cut.next().unwrap()).unwrap();
        let valid_time = match point {
            Some((_, valid)) => Interval::at(Timestamp(valid as i64)).unwrap(),
            None => Interval::from_micros(0, VALID as i64).unwrap(),
        };
        let basis = Basis::new(cut, seen, system_time.upper()).unwrap();
        let mut resolver = HistoryResolver::new_with_basis(
            TemporalBounds { valid_time, system_time },
            true,
            media.memory.clone(),
            basis,
        )
        .unwrap();
        let mut rows = Vec::new();
        for segment in self.state.head().snapshot().iter_segments(&media.table) {
            if let Some((key, _)) = point {
                let (leaf, range) = segment.iid_rows(media.iids[key], Some(&media.memory)).unwrap();
                if let Some(leaf) = leaf {
                    for i in range {
                        rows.push((leaf.headers[i], segment.row_at(leaf.located[i]).unwrap()));
                    }
                }
            } else {
                rows.extend(segment.ordered_events().unwrap().into_iter().map(|r| (r.header, r.source)));
            }
        }
        rows.sort_unstable_by_key(|(h, _)| (h.iid, Reverse(h.system_from), Reverse(h.commit_position)));
        let mut actual = vec![[[None; VALID]; KEYS]; expected.len()];
        for (header, source) in rows {
            let key = media.iids.iter().position(|iid| *iid == header.iid).unwrap();
            let mut payload = None;
            resolver
                .resolve_fragments(&header, |valid, system| {
                    let v = *payload.get_or_insert_with(|| {
                        let doc = source.batch.view().read_put_document(source.row).unwrap();
                        assert_eq!(doc["_id"], Value::I64(key as i64));
                        let Value::I64(v) = doc["v"] else { panic!("unexpected payload") };
                        v
                    });
                    let lo = expected.partition_point(|(time, _)| *time < system.lower());
                    let hi = expected.partition_point(|(time, _)| *time < system.upper());
                    for image in &mut actual[lo..hi] {
                        for cell in &mut image[key][valid.lower().0 as usize..valid.upper().0 as usize] {
                            assert!(cell.replace(v).is_none(), "overlap seed {seed} step {step}");
                        }
                    }
                    Ok(())
                })
                .unwrap();
        }
        for ((time, want), got) in expected.iter().zip(&actual) {
            for key in 0..KEYS {
                if let Some((k, v)) = point {
                    if key == k {
                        assert_eq!(
                            got[key][v], want[key][v],
                            "seed {seed} step {step} {time:?} point {k}/{v}"
                        );
                    }
                } else {
                    assert_eq!(got[key], want[key], "seed {seed} step {step} {time:?} key {key}");
                }
            }
        }
        actual
    }
}

enum Action {
    Write(Edit),
    Current,
    Historical,
    Fork,
    Replay,
    Merge,
    Scan,
}

fn action(step: usize, rng: &mut SplitMix64, branches: usize, pending: bool) -> Action {
    use Action::*;
    match step {
        0 | 1 => Write(Edit::Put(rng.next() as i64)),
        2 => Fork,
        3 => Write(Edit::Delete),
        4 => Current,
        5 => Historical,
        6 => Write(Edit::Erase),
        7 => Replay,
        8 => Merge,
        9 => Scan,
        _ => match rng.pick(100) {
            0..=19 => Write(Edit::Put(rng.next() as i64)),
            20..=25 => Write(Edit::Delete),
            26..=28 => Write(Edit::Erase),
            29..=51 => Current,
            52..=76 => Historical,
            77..=81 if branches < 4 => Fork,
            82..=85 if pending => Replay,
            86..=89 if pending => Merge,
            _ => Scan,
        },
    }
}

async fn simulate(media: &Media, seed: u64, steps: usize, coverage: &mut Coverage) -> [u8; 32] {
    let mut rng = SplitMix64(seed);
    let genesis = HeadState::empty(
        SpaceId::catalog(DatabaseId([1; 16])),
        DbHead::genesis([1; 16]),
        &media.store,
        PageCache::new(media.memory.clone()),
        Default::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let mut branches = vec![Branch::new(genesis, vec![(Timestamp(0), [[None; VALID]; KEYS])], media)];
    for step in 0..steps {
        // Start with an overlapping correction, a fork, then a child-only delete and erase.
        let index = if (3..=9).contains(&step) { 1 } else { rng.pick(branches.len()) };
        let count = branches.len();
        let branch = &mut branches[index];
        let key = if step < 10 { 0 } else { rng.pick(KEYS) };
        let valid = match step {
            0 => 4,
            1 => 2,
            3..=5 => 5,
            _ => rng.pick(VALID),
        };
        let end = if step <= 3 { 12 } else { valid + 1 + rng.pick(VALID - valid) };
        let latest = branch.truth.len() - 1;
        match action(step, &mut rng, count, !branch.journal.is_empty()) {
            Action::Write(edit) => {
                branch.commit(media, step, key, valid..end, edit, coverage).await;
                if matches!(edit, Edit::Erase) {
                    branch.check(media, 0..latest + 2, None, seed, step);
                } else {
                    branch.check(media, latest + 1..latest + 2, Some((key, valid)), seed, step);
                }
            }
            Action::Current => {
                branch.check(media, latest..latest + 1, Some((key, valid)), seed, step);
                coverage.current += 1;
            }
            Action::Historical => {
                let cut = if step == 5 { 2 } else { rng.pick(latest) };
                branch.check(media, cut..cut + 1, Some((key, valid)), seed, step);
                coverage.historical += 1;
            }
            Action::Fork => {
                let child = branch.fork(count as u8 + 1, media);
                child.check(media, 0..latest + 1, None, seed, step);
                branches.push(child);
                coverage.branches += 1;
            }
            Action::Replay => {
                branch.replay(media);
                branch.check(media, 0..latest + 1, None, seed, step);
                coverage.replays += 1;
            }
            Action::Merge => {
                branch.merge(media, coverage);
                branch.check(media, 0..latest + 1, None, seed, step);
                coverage.merges += 1;
            }
            Action::Scan => {
                let cut = rng.pick(latest + 1);
                branch.check(media, cut..cut + 1, None, seed, step);
                coverage.scans += 1;
            }
        }
    }
    let mut hash = Sha256::new();
    for branch in branches {
        hash.update(branch.state.cut().basis.database_id());
        let images = branch.check(media, 0..branch.truth.len(), None, seed, steps);
        for ((time, _), image) in branch.truth.iter().zip(images) {
            hash.update(time.0.to_le_bytes());
            for cell in image.into_iter().flatten() {
                hash.update([u8::from(cell.is_some())]);
                if let Some(v) = cell {
                    hash.update(v.to_le_bytes());
                }
            }
        }
    }
    hash.finalize().into()
}

#[test]
fn vopr_sync_seed_replays_bit_for_bit_identically() {
    let driver = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
    let run = || {
        let media = Media::new(&driver);
        let mut coverage = Coverage::default();
        let hash = driver.block_on(simulate(&media, 42, 120, &mut coverage));
        (hash, coverage)
    };
    assert_eq!(run(), run());
}

#[test]
fn vopr_sync_multi_seed_bitemporal_sweep() {
    fn setting(name: &str, default: usize) -> usize {
        std::env::var(name).map_or(default, |v| v.parse().unwrap())
    }
    let seeds = setting("RTDB_VOPR_SEEDS", 50);
    let steps = setting("RTDB_VOPR_STEPS", 120);
    let driver = DeterministicEffects::new(Seed(0), FaultPlan::empty()).unwrap();
    let media = Media::new(&driver);
    let mut coverage = Coverage::default();
    let start = Instant::now();
    driver.block_on(async {
        for seed in 0..seeds {
            simulate(&media, seed as u64, steps, &mut coverage).await;
        }
    });
    let rate = seeds as f64 / start.elapsed().as_secs_f64();
    let Coverage {
        writes,
        updates,
        retractions,
        current,
        historical,
        scans,
        branches,
        erasures,
        merges,
        masked_puts,
        replays,
    } = coverage;
    assert!(
        [
            writes,
            updates,
            retractions,
            current,
            historical,
            scans,
            branches,
            erasures,
            merges,
            masked_puts,
            replays
        ]
        .into_iter()
        .all(|n| n > 0),
        "{coverage:?}"
    );
    println!("{seeds} seeds x {steps} steps: {rate:.2} seeds/sec {coverage:?}");
}
