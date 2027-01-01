use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
    time::Duration,
};

use rtdb_guidance::{
    BranchLineage, BranchStep, EdgeBitmap, ExtremityTracker, FaultMutation, FrontierCorpus,
    FrontierRecord, METRIC_MAX_BRANCH_DEPTH, METRIC_MAX_PINNED_CUTS, METRIC_MAX_RETRIES,
    METRIC_MAX_UNCOLLECTED_TOMBSTONES, SemanticHasher, StateDeduper, StateNovelty, log2_bucket,
    sancov_is_compiled, sancov_reset, sancov_snapshot_into, shrink_lineage,
};
use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinTerms};
use rtdb_read::{
    filter::{Predicate, ValidSelect},
    query::{Answer, Projection, Query, Shape},
};
use rtdb_submit::submit::{EraseScope, Evidence, Instant, Mutation, PutRow, Refusal, Submit, Term};
use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime, Value};
use rtdb_query::sections::read::{AnswerWitness, ReadRefusal};
use super::Model;
use rtdb_fold_persisted::sections::{HistoryFloorRaised, HistoryPinReleased};
use rtdb_storage_encoding::schema::Framed;
use rtdb_history::history_pin::feed_pin_name;
use {rtdb_storage_encoding::coord::{DatabaseId, LogId, Version}, rtdb_value::timestamp::Timestamp, rtdb_domain::{scope::{DecisionScope, ScopeFilter}, retry_identity::RetryIdentity}};

const NUM_PLACES: usize = 2;
const NUM_ENTITIES: u8 = 8;
const NUM_UNITS: usize = 16;
const ALL_UNITS_MASK: u16 = u16::MAX;
const MAX_BRANCHES: usize = 3;
const MAX_PINS_PER_BRANCH: usize = 3;
const MAX_FRONTIER: usize = 32;
const MAX_FRONTIER_DEPTH: u32 = 160;
const DEFAULT_MAX_TREE_DEPTH: u32 = 4;
const FANOUT_BRANCHES: usize = 32;
const CHILD_BURST_STEPS: usize = 8;
const LINEAR_TRAJECTORY_LEN: usize = 64;
const FRONTIER_ENV_VAR: &str = "RTDB_VOPR_FRONTIER_FILE";

const PLACES: [&[u8]; NUM_PLACES] = [b"p0", b"p1"];
const UNITS: [&[u8]; NUM_UNITS] = [
    b"unit/u00",
    b"unit/u01",
    b"unit/u02",
    b"unit/u03",
    b"unit/u04",
    b"unit/u05",
    b"unit/u06",
    b"unit/u07",
    b"unit/u08",
    b"unit/u09",
    b"unit/u10",
    b"unit/u11",
    b"unit/u12",
    b"unit/u13",
    b"unit/u14",
    b"unit/u15",
];

const FEATURE_COUNT: usize = 18;
const RARE_COMPOUND_START: usize = 8;

const FEATURE_NAMES: [&str; FEATURE_COUNT] = [
    "backdated_overwrite_mid_interval",
    "retract_then_reinsert_same_vt",
    "branch_fork_after_multi_cut_history",
    "erasure_after_branch_fork",
    "erased_unit_hidden_on_child_and_parent",
    "unpinned_cut_readable_before_floor_advance",
    "pin_protects_cut_across_floor_advance",
    "pin_release_then_reclaim_boundary",
    "compound_branch_erasure_and_historical_read",
    "compound_pin_floor_retract_and_backdate",
    "deep_multi_branch_divergence",
    "compound_erasure_reinsert_different_unit_after_purge",
    "compound_triple_split_with_partial_erasure",
    "compound_nested_grandchild_lineage_erasure",
    "compound_dual_pin_waterfall_reclaim_boundary",
    "compound_retract_erase_reinsert_historical_diff",
    "compound_cross_table_erasure_atomic_mask",
    "compound_deep_branch_pin_purge_reclaim_cycle",
];

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Feature {
    BackdatedOverwriteMidInterval = 0,
    RetractThenReinsertSameVt = 1,
    BranchForkAfterMultiCutHistory = 2,
    ErasureAfterBranchFork = 3,
    ErasedUnitHiddenOnChildAndParent = 4,
    UnpinnedCutReadableBeforeFloorAdvance = 5,
    PinProtectsCutAcrossFloorAdvance = 6,
    PinReleaseThenReclaimBoundary = 7,
    CompoundBranchErasureAndHistoricalRead = 8,
    CompoundPinFloorRetractAndBackdate = 9,
    DeepMultiBranchDivergence = 10,
    CompoundErasureReinsertDifferentUnitAfterPurge = 11,
    CompoundTripleSplitWithPartialErasure = 12,
    CompoundNestedGrandchildLineageErasure = 13,
    CompoundDualPinWaterfallReclaimBoundary = 14,
    CompoundRetractEraseReinsertHistoricalDiff = 15,
    CompoundCrossTableErasureAtomicMask = 16,
    CompoundDeepBranchPinPurgeReclaimCycle = 17,
}

impl Feature {
    #[inline]
    const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }
}

#[derive(Clone, Copy, Debug)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[inline]
    fn range_usize(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % bound
    }

    #[inline]
    fn gen_bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

#[inline]
fn fnv_mix(mut hash: u64, value: u64) -> u64 {
    hash ^= value;
    hash.wrapping_mul(0x0000_0100_0000_01b3)
}

fn complete<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..64 {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
    }
    panic!("Model read yielded unexpectedly past bound");
}

fn notes_table() -> &'static TableName {
    static NOTES: OnceLock<TableName> = OnceLock::new();
    NOTES.get_or_init(|| TableName::new("app", "notes").unwrap())
}

fn ledger_table() -> &'static TableName {
    static LEDGER: OnceLock<TableName> = OnceLock::new();
    LEDGER.get_or_init(|| TableName::new("app", "ledger").unwrap())
}

fn places_set() -> &'static BTreeSet<Vec<u8>> {
    static SET: OnceLock<BTreeSet<Vec<u8>>> = OnceLock::new();
    SET.get_or_init(|| PLACES.iter().map(|p| p.to_vec()).collect())
}

fn define_tables() -> Vec<Mutation> {
    vec![
        Mutation::Define(TableDef {
            table: notes_table().clone(),
            columns: vec![ColumnDef {
                name: "body".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: vec![IndexDef {
                name: "by_body".into(),
                kind: IndexKind::Ordered {
                    columns: vec!["body".into()],
                },
            }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }),
        Mutation::Define(TableDef {
            table: ledger_table().clone(),
            columns: vec![ColumnDef {
                name: "body".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: vec![IndexDef {
                name: "by_body".into(),
                kind: IndexKind::Ordered {
                    columns: vec!["body".into()],
                },
            }],
            valid_mode: true.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }),
    ]
}

fn retry_key(branch_tag: u64, seq: u64) -> RetryIdentity {
    let mut payload = [0u8; 16];
    payload[..8].copy_from_slice(&branch_tag.to_be_bytes());
    payload[8..].copy_from_slice(&seq.to_be_bytes());
    if payload == [0u8; 16] {
        payload[15] = 1;
    }
    RetryIdentity::perpetual(payload).unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SlicePayload {
    body: String,
    unit_idx: u8,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Segment {
    from: i64,
    to: Option<i64>,
    payload: Option<SlicePayload>,
}

impl Segment {
    fn valid_time(&self) -> ValidTime {
        ValidTime {
            from: self.from,
            to: self.to,
        }
    }
}

#[inline]
fn end_lt(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (Some(x), Some(y)) => x < y,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

#[inline]
fn end_gt(a: Option<i64>, b: i64) -> bool {
    match a {
        None => true,
        Some(x) => x > b,
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct EntityTimeline {
    segments: Vec<Segment>,
}

impl EntityTimeline {
    fn overwrite(&mut self, from: i64, to: Option<i64>, payload: Option<SlicePayload>) -> bool {
        if let Some(end) = to {
            assert!(from < end, "invalid valid-time interval [{from}, {end})");
        }
        let mut split_live_mid_interval = false;
        let mut next = Vec::with_capacity(self.segments.len() + 2);
        for seg in &self.segments {
            let no_overlap_left = match seg.to {
                Some(seg_end) => seg_end <= from,
                None => false,
            };
            let no_overlap_right = match to {
                Some(end) => seg.from >= end,
                None => false,
            };
            if no_overlap_left || no_overlap_right {
                next.push(seg.clone());
                continue;
            }
            let has_left = seg.from < from;
            let has_right = match to {
                Some(end) => end_gt(seg.to, end),
                None => false,
            };
            if has_left && has_right && seg.payload.is_some() && payload.is_some() {
                split_live_mid_interval = true;
            }
            if has_left {
                next.push(Segment {
                    from: seg.from,
                    to: Some(from),
                    payload: seg.payload.clone(),
                });
            }
            if has_right {
                next.push(Segment {
                    from: to.unwrap(),
                    to: seg.to,
                    payload: seg.payload.clone(),
                });
            }
        }
        next.push(Segment { from, to, payload });
        next.sort_by(|a, b| a.from.cmp(&b.from).then_with(|| end_lt(a.to, b.to).cmp(&false)));
        self.segments = next;
        split_live_mid_interval
    }

    fn visible_rows(
        &self,
        place_idx: u8,
        entity_id: u8,
        closed_mask: u16,
        select: ValidSelect,
        out: &mut Vec<CanonicalRow>,
    ) {
        for seg in &self.segments {
            let Some(payload) = &seg.payload else {
                continue;
            };
            if (closed_mask & (1u16 << payload.unit_idx)) != 0 {
                continue;
            }
            let vt = seg.valid_time();
            if select.admits(&vt) {
                out.push((place_idx, entity_id, seg.from, seg.to, payload.body.clone()));
            }
        }
    }

    fn has_live_unit(&self, unit_idx: u8, closed_mask: u16) -> bool {
        if (closed_mask & (1u16 << unit_idx)) != 0 {
            return false;
        }
        self.segments
            .iter()
            .any(|seg| seg.payload.as_ref().is_some_and(|p| p.unit_idx == unit_idx))
    }

    fn visible_slice_count(&self, closed_mask: u16) -> usize {
        self.segments
            .iter()
            .filter(|seg| {
                seg.payload
                    .as_ref()
                    .is_some_and(|p| (closed_mask & (1u16 << p.unit_idx)) == 0)
            })
            .count()
    }

    fn newly_created_erasure_hole(&self, newly_erased_unit: u8, closed_mask: u16) -> Option<i64> {
        let mut live_before = false;
        let mut new_hole_vt = None;
        for seg in &self.segments {
            match &seg.payload {
                Some(p) if p.unit_idx == newly_erased_unit => {
                    if live_before && new_hole_vt.is_none() {
                        new_hole_vt = Some(seg.from);
                    }
                }
                Some(p) if (closed_mask & (1u16 << p.unit_idx)) == 0 => {
                    if new_hole_vt.is_some() {
                        return new_hole_vt;
                    }
                    live_before = true;
                }
                _ => {}
            }
        }
        None
    }
}

type CanonicalRow = (u8, u8, i64, Option<i64>, String);

#[derive(Clone, Default)]
struct CutTruth {
    notes: imbl::OrdMap<(u8, u8), Arc<EntityTimeline>>,
    ledger: imbl::OrdMap<(u8, u8), Arc<EntityTimeline>>,
}

impl CutTruth {
    fn query_table(
        &self,
        is_ledger: bool,
        closed_mask: u16,
        select: ValidSelect,
    ) -> Vec<CanonicalRow> {
        let map = if is_ledger { &self.ledger } else { &self.notes };
        let mut rows = Vec::new();
        for (&(place_idx, entity_id), tl) in map.iter() {
            tl.visible_rows(place_idx, entity_id, closed_mask, select, &mut rows);
        }
        rows.sort();
        rows
    }

    fn has_live_unit(&self, is_ledger: bool, unit_idx: u8, closed_mask: u16) -> bool {
        let map = if is_ledger { &self.ledger } else { &self.notes };
        map.values().any(|tl| tl.has_live_unit(unit_idx, closed_mask))
    }
}

#[derive(Clone, Debug)]
struct PinRecord {
    after: u64,
    clamped_reclaim: bool,
}

#[derive(Clone, Default)]
struct EntityMeta {
    retracted_intervals: Vec<(i64, Option<i64>)>,
    backdated: bool,
    retracted: bool,
    erased_units_on_entity: u16,
    reinserted_after_erasure: bool,
}

#[derive(Clone)]
struct BranchOracle {
    id: [u8; 16],
    tag: u64,
    birth: u64,
    floor: u64,
    head: u64,
    clock: i64,
    retry_seq: u64,
    depth_in_lineage: u8,
    linked_parent: Option<(usize, u64)>,
    live_children_births: BTreeMap<usize, u64>,
    closed_mask: u16,
    pending_ancestral_erases: Vec<(i64, u16)>,
    purged_ancestral_units: u16,
    pins: BTreeMap<u64, PinRecord>,
    cuts: imbl::OrdMap<u64, Arc<CutTruth>>,
    entity_meta: imbl::OrdMap<(u8, u8), EntityMeta>,
    diverged_writes: u32,
    forked_from_historical_cut: bool,
    erased_after_fork: bool,
    pin_clamped_once: bool,
    /// Two-tier pin waterfall stage (survives `fork_snapshot()` intact!):
    /// 0 = initial, 1 = clamped by lowest pin P1 while a higher pin P2 > P1 exists,
    /// 2 = P1 released and reclaim advanced past P1 while clamping at P2,
    /// 3 = P2 released and next reclaim jumps past P2 (fires `CompoundDualPinWaterfallReclaimBoundary`!).
    pin_waterfall_stage: u8,
    pin_waterfall_second_cut: Option<u64>,
    observed_unpinned_cut: Option<u64>,
    pin_released_for_reclaim: Option<u64>,
    lifecycle_stage: u8,
}

impl BranchOracle {
    fn head_truth(&self) -> &Arc<CutTruth> {
        &self.cuts[&self.head]
    }

    fn push_cut(&mut self, truth: Arc<CutTruth>) -> u64 {
        self.head += 1;
        self.cuts.insert(self.head, truth);
        self.head
    }

    fn nearest_retained_cut(&self, cut: u64, min_cut: u64) -> u64 {
        let lo = self.floor.max(min_cut);
        let target = cut.clamp(lo, self.head);
        if self.cuts.contains_key(&target) {
            return target;
        }
        self.cuts
            .range(lo..=target)
            .next_back()
            .or_else(|| self.cuts.range(target..=self.head).next())
            .map(|(&k, _)| k)
            .unwrap_or(self.head)
    }

    fn pick_retained_cut(&self, rng: &mut SplitMix64, min_cut: u64, exclude_head: bool) -> u64 {
        let lo = self.floor.max(min_cut);
        let hi = if exclude_head {
            self.head.saturating_sub(1)
        } else {
            self.head
        };
        let choices: Vec<u64> = self.cuts.range(lo..=hi).map(|(&k, _)| k).collect();
        if choices.is_empty() {
            self.head
        } else {
            choices[rng.range_usize(choices.len())]
        }
    }

    fn min_pin_cut(&self) -> Option<u64> {
        self.pins.values().map(|p| p.after).min()
    }

    fn distinct_pin_cuts(&self) -> Vec<u64> {
        let mut cuts: Vec<u64> = self.pins.values().map(|p| p.after).collect();
        cuts.sort_unstable();
        cuts.dedup();
        cuts
    }

    fn min_live_child_birth(&self) -> Option<u64> {
        self.live_children_births.values().copied().min()
    }

    fn expected_floor(&self, requested: u64) -> u64 {
        let mut limit = requested;
        if let Some(pin_min) = self.min_pin_cut() {
            limit = limit.min(pin_min);
        }
        if let Some(fork_min) = self.min_live_child_birth() {
            limit = limit.min(fork_min);
        }
        self.floor.max(limit)
    }

    fn live_units_by_table(&self) -> (u16, u16) {
        let truth = self.head_truth();
        let mask = |table: &imbl::OrdMap<(u8, u8), Arc<EntityTimeline>>| {
            table.values()
                .flat_map(|timeline| &timeline.segments)
                .filter_map(|segment| segment.payload.as_ref())
                .fold(0u16, |units, payload| units | (1u16 << payload.unit_idx))
                & !self.closed_mask
        };
        (mask(&truth.notes), mask(&truth.ledger))
    }

    fn live_units_present(&self) -> u16 {
        let (notes, ledger) = self.live_units_by_table();
        notes | ledger
    }
}

struct BranchSlot {
    db: Model,
    oracle: BranchOracle,
}

#[derive(Clone, Copy, Debug)]
enum StrategyProfile {
    Balanced,
    BitemporalChaos,
    BranchAndErase,
    PinAndReclaim,
    PurgeAndReinsert,
    DeepLifecycle,
}

const ALL_PROFILES: [StrategyProfile; 6] = [
    StrategyProfile::Balanced,
    StrategyProfile::BitemporalChaos,
    StrategyProfile::BranchAndErase,
    StrategyProfile::PinAndReclaim,
    StrategyProfile::PurgeAndReinsert,
    StrategyProfile::DeepLifecycle,
];

struct Universe {
    branches: Vec<BranchSlot>,
    next_branch_id: u64,
    next_pin_id: u64,
    step_depth: u32,
    active_features: u32,
    fired_divergence_compound: bool,
    total_erases: u32,
    total_forks: u32,
    total_purges: u32,
    total_reclaims: u32,
}

impl Universe {
    fn new() -> Self {
        let id = make_db_id(1);
        let mut db = Model::create(id, [9; 32]);
        let request = Submit {
            blinding: None,
            database_id: LogId::of(DatabaseId(id)).bytes(),
            retry_key: retry_key(1, 1),
            guards: Vec::new(),

            within: None,
            ops: define_tables(),
        };
        let evidence = db
            .submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(1))
            .expect("bootstrap schema submit");
        assert!(matches!(evidence, Evidence::Applied { .. }));
        assert_eq!(db.cut().basis.position(), 1);

        let mut cuts = imbl::OrdMap::new();
        let empty = Arc::new(CutTruth::default());
        cuts.insert(0, Arc::clone(&empty));
        cuts.insert(1, empty);

        let oracle = BranchOracle {
            id,
            tag: 1,
            birth: 0,
            floor: 0,
            head: 1,
            clock: 1,
            retry_seq: 1,
            depth_in_lineage: 0,
            linked_parent: None,
            live_children_births: BTreeMap::new(),
            closed_mask: 0,
            pending_ancestral_erases: Vec::new(),
            purged_ancestral_units: 0,
            pins: BTreeMap::new(),
            cuts,
            entity_meta: imbl::OrdMap::new(),
            diverged_writes: 0,
            forked_from_historical_cut: false,
            erased_after_fork: false,
            pin_clamped_once: false,
            pin_waterfall_stage: 0,
            pin_waterfall_second_cut: None,
            observed_unpinned_cut: None,
            pin_released_for_reclaim: None,
            lifecycle_stage: 0,
        };

        Self {
            branches: vec![BranchSlot { db, oracle }],
            next_branch_id: 2,
            next_pin_id: 1,
            step_depth: 0,
            active_features: 0,
            fired_divergence_compound: false,
            total_erases: 0,
            total_forks: 0,
            total_purges: 0,
            total_reclaims: 0,
        }
    }

    /// Snapshot the universe mid-run via O(1) CoW `Model::fork_snapshot()`.
    /// Returns `(cloned_universe, total_db_fork_duration, db_fork_count)`.
    fn fork_snapshot(&self) -> (Self, Duration, usize) {
        let mut new_branches = Vec::with_capacity(self.branches.len());
        let mut fork_dur = Duration::ZERO;
        let host = rtdb_effects::system::monotonic();
        for slot in &self.branches {
            let start = host.now();
            let db = slot.db.fork_snapshot();
            fork_dur += host.now().duration_since(start);

            new_branches.push(BranchSlot { db, oracle: slot.oracle.clone() });
        }
        let count = new_branches.len();
        (
            Self {
                branches: new_branches,
                next_branch_id: self.next_branch_id,
                next_pin_id: self.next_pin_id,
                step_depth: self.step_depth,
                active_features: self.active_features,
                fired_divergence_compound: self.fired_divergence_compound,
                total_erases: self.total_erases,
                total_forks: self.total_forks,
                total_purges: self.total_purges,
                total_reclaims: self.total_reclaims,
            },
            fork_dur,
            count,
        )
    }

    /// Bitmask of rare compound features (`8..18`) for which this mid-run checkpoint already
    /// holds the multi-step prerequisites.
    fn precursor_mask(&self) -> u32 {
        let mut mask = 0u32;
        for slot in &self.branches {
            let o = &slot.oracle;
            if o.closed_mask != 0
                && o.head > o.floor + 2
                && (self.branches.len() > 1 || o.forked_from_historical_cut)
            {
                mask |= Feature::CompoundBranchErasureAndHistoricalRead.bit();
            }
            if o.pin_clamped_once
                && !o.pins.is_empty()
                && o.entity_meta.values().any(|m| m.backdated || m.retracted)
            {
                mask |= Feature::CompoundPinFloorRetractAndBackdate.bit();
            }
            if self.branches.len() >= 2
                && self.branches[1..].iter().any(|b| b.oracle.diverged_writes >= 1)
            {
                mask |= Feature::DeepMultiBranchDivergence.bit();
            }
            if !o.pending_ancestral_erases.is_empty() || o.purged_ancestral_units != 0 {
                mask |= Feature::CompoundErasureReinsertDifferentUnitAfterPurge.bit();
            }
            let (notes, ledger) = o.live_units_by_table();
            let has_live_units = (notes | ledger) != 0;
            if has_live_units && o.entity_meta.values().any(|m| m.backdated) {
                mask |= Feature::CompoundTripleSplitWithPartialErasure.bit();
            }
            if o.head.saturating_sub(o.floor) >= 4 && has_live_units {
                mask |= Feature::CompoundNestedGrandchildLineageErasure.bit();
            }
            let mut pins = o.pins.values();
            let multiple_cuts = pins.next().is_some_and(|first| pins.any(|pin| pin.after != first.after));
            if o.pin_waterfall_stage >= 1 || multiple_cuts {
                mask |= Feature::CompoundDualPinWaterfallReclaimBoundary.bit();
            }
            if o.entity_meta
                .values()
                .any(|m| m.backdated && m.retracted && m.erased_units_on_entity != 0)
            {
                mask |= Feature::CompoundRetractEraseReinsertHistoricalDiff.bit();
            }
            if notes & ledger != 0 {
                mask |= Feature::CompoundCrossTableErasureAtomicMask.bit();
            }
            if o.lifecycle_stage >= 3 {
                mask |= Feature::CompoundDeepBranchPinPurgeReclaimCycle.bit();
            }
        }
        mask
    }

    /// Monotonic multi-step progress counter across all compound state machines so mid-run
    /// children that climb closer to a deep compound state are CoW-snapshotted into the frontier.
    fn stage_progress(&self) -> u32 {
        let mut p = 0u32;
        for slot in &self.branches {
            let o = &slot.oracle;
            p += o.pin_waterfall_stage as u32 * 2;
            p += o.lifecycle_stage as u32;
            if !o.pending_ancestral_erases.is_empty() {
                p += 2;
            }
            if o.purged_ancestral_units != 0 {
                p += 4;
            }
            if o.pin_clamped_once {
                p += 1;
            }
            for m in o.entity_meta.values() {
                let mut ep = 0u32;
                if m.backdated {
                    ep += 1;
                }
                if m.retracted {
                    ep += 1;
                }
                if m.erased_units_on_entity != 0 {
                    ep += 2;
                }
                if m.reinserted_after_erasure {
                    ep += 2;
                }
                p = p.max(ep + 4);
            }
        }
        p += self.branches[1..]
            .iter()
            .map(|s| s.oracle.diverged_writes.min(2))
            .sum::<u32>();
        p
    }

    /// Canonical 64-bit semantic state hash over abstract engine topology and lifecycle state
    /// (active branch count/depth bucket, pinned-cut count bucket, uncollected-tombstone bucket,
    /// live-row count bucket, erasure/purge flags, history-span bucket) — completely independent
    /// of pointer addresses, branch IDs, retry counters, wall clocks, or raw payload bytes.
    fn semantic_state_hash(&self) -> u64 {
        let mut h = SemanticHasher::new();
        let active_branches = self.branches.len() as u64;
        let max_depth = self
            .branches
            .iter()
            .map(|s| u64::from(s.oracle.depth_in_lineage))
            .max()
            .unwrap_or(0);
        h.write_u64(active_branches | (log2_bucket(max_depth) << 4));
        h.write_u64(u64::from(self.precursor_mask()));
        h.write_bool(self.fired_divergence_compound);

        let mut signatures = [0; MAX_BRANCHES];
        let branch_sigs = &mut signatures[..self.branches.len()];
        for (idx, slot) in self.branches.iter().enumerate() {
            let o = &slot.oracle;
            let truth = o.head_truth();
            let live_notes: u64 = truth
                .notes
                .values()
                .map(|tl| tl.visible_slice_count(o.closed_mask) as u64)
                .sum();
            let live_ledger: u64 = truth
                .ledger
                .values()
                .map(|tl| tl.visible_slice_count(o.closed_mask) as u64)
                .sum();
            let uncollected_tombstones = u64::from(o.closed_mask.count_ones())
                + (o.pending_ancestral_erases.len() as u64)
                + u64::from(o.purged_ancestral_units.count_ones());
            let history_span = o.head.saturating_sub(o.floor);

            let flags = u64::from(idx == 0)
                | (u64::from(o.closed_mask != 0) << 1)
                | (u64::from(!o.pending_ancestral_erases.is_empty()) << 2)
                | (u64::from(o.purged_ancestral_units != 0) << 3)
                | (u64::from(o.forked_from_historical_cut) << 4)
                | (u64::from(o.erased_after_fork) << 5)
                | (u64::from(o.pin_clamped_once) << 6)
                | (u64::from(o.observed_unpinned_cut.is_some()) << 7)
                | (u64::from(o.pin_released_for_reclaim.is_some()) << 8)
                | (u64::from(o.pin_waterfall_stage & 0x3) << 9)
                | (u64::from(o.lifecycle_stage.min(7)) << 11)
                | (u64::from(o.linked_parent.is_some()) << 14)
                | (u64::from(!o.live_children_births.is_empty()) << 15);

            let mut bh = SemanticHasher::new();
            bh.write_u64(flags);
            bh.write_u64(log2_bucket(u64::from(o.depth_in_lineage)));
            bh.write_u64(log2_bucket(o.pins.len() as u64));
            bh.write_u64(log2_bucket(uncollected_tombstones));
            bh.write_u64(log2_bucket(live_notes + live_ledger));
            bh.write_u64(log2_bucket(history_span));
            bh.write_u64(log2_bucket(u64::from(o.diverged_writes)));
            branch_sigs[idx] = bh.finish();
        }
        // Keep root first and sort child branch signatures so slot permutations collapse.
        if branch_sigs.len() > 2 {
            branch_sigs[1..].sort_unstable();
        }
        for &sig in branch_sigs.iter() {
            h.write_u64(sig);
        }
        h.finish()
    }

    fn state_hash(&self) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        h = fnv_mix(h, self.branches.len() as u64);
        h = fnv_mix(h, self.step_depth as u64);
        h = fnv_mix(h, self.active_features as u64);
        for slot in &self.branches {
            h = fnv_mix(h, slot.oracle.tag);
            h = fnv_mix(h, slot.oracle.floor);
            h = fnv_mix(h, slot.oracle.head);
            h = fnv_mix(h, slot.oracle.closed_mask as u64);
            h = fnv_mix(h, slot.oracle.pins.len() as u64);
            h = fnv_mix(h, slot.db.cut().basis.position());
        }
        h
    }

    fn build_query(is_ledger: bool, valid: ValidSelect) -> Query {
        Query {
            predicate: Predicate {
                table: if is_ledger {
                    ledger_table().clone()
                } else {
                    notes_table().clone()
                },
                partition_in: places_set().clone(),
                partition_prefixes: BTreeSet::new(),
                valid,
                filter: None,
            },
            shape: Shape::PrimaryRows {
                project: Projection::All,
                limit: 256,
                after: None,
                include_system_from: false,
            },
            staged: Default::default(),
            section_after: None,
        }
    }

    fn read_db_batch(
        db: &Model,
        specs: &[(bool, ValidSelect)],
        at: Option<u64>,
    ) -> Result<Vec<Vec<CanonicalRow>>, ReadRefusal> {
        let queries: Vec<Query> = specs
            .iter()
            .map(|&(is_ledger, valid)| Self::build_query(is_ledger, valid))
            .collect();
        let read = complete(db.read_with_options(&queries, at, &ScopeFilter::Database, None, AnswerWitness::Inline))?;
        let mut results = Vec::with_capacity(read.result.answers.len());
        for ans in read.result.answers {
            let Answer::Rows { rows, .. } = ans.answer else {
                panic!("expected PrimaryRows answer");
            };
            let mut out: Vec<CanonicalRow> = rows
                .into_iter()
                .map(|(row, _)| canonicalize_row(row))
                .collect();
            out.sort();
            results.push(out);
        }
        Ok(results)
    }

    fn assert_branch_batch_matches(
        slot: &BranchSlot,
        specs: &[(bool, ValidSelect)],
        at: Option<u64>,
    ) {
        let cut = at.unwrap_or(slot.oracle.head);
        let truth = slot
            .oracle
            .cuts
            .get(&cut)
            .expect("oracle must retain cut >= floor");
        let actual_batch = Self::read_db_batch(&slot.db, specs, at).unwrap_or_else(|error| {
            panic!(
                "retained cut {cut} (floor={}, head={}, branch={}) unexpectedly failed read: {error:?}",
                slot.oracle.floor, slot.oracle.head, slot.oracle.tag
            )
        });
        for (&(is_ledger, valid), actual) in specs.iter().zip(actual_batch.iter()) {
            let expected = truth.query_table(is_ledger, slot.oracle.closed_mask, valid);
            assert_eq!(
                actual,
                &expected,
                "oracle mismatch on branch={} table={} cut={cut:?} valid={valid:?} closed_mask={:#06x}",
                slot.oracle.tag,
                if is_ledger { "ledger" } else { "notes" },
                slot.oracle.closed_mask
            );
        }
    }

    fn assert_retired_cut_fails(slot: &BranchSlot, retired_cut: u64) {
        assert!(
            retired_cut < slot.oracle.floor,
            "expected retired_cut < floor"
        );
        let res = Self::read_db_batch(&slot.db, &[(false, ValidSelect::All)], Some(retired_cut));
        assert!(
            res.is_err(),
            "retired cut {retired_cut} below floor {} on branch {} must fail",
            slot.oracle.floor,
            slot.oracle.tag
        );
    }

    fn verify_all_invariants(&self, rng: &mut SplitMix64) {
        for slot in &self.branches {
            assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
            let vt_point = ((rng.range_usize(11)) * 10 + 5) as i64;
            let ov_from = ((rng.range_usize(7)) * 10) as i64;
            let ov_to = ov_from + 30;
            Self::assert_branch_batch_matches(
                slot,
                &[
                    (false, ValidSelect::All),
                    (true, ValidSelect::All),
                    (true, ValidSelect::At(vt_point)),
                    (
                        true,
                        ValidSelect::Overlaps(ValidTime {
                            from: ov_from,
                            to: Some(ov_to),
                        }),
                    ),
                ],
                None,
            );

            if slot.oracle.floor >= 1 && slot.oracle.floor < slot.oracle.head {
                Self::assert_branch_batch_matches(
                    slot,
                    &[(false, ValidSelect::All), (true, ValidSelect::All)],
                    Some(slot.oracle.floor),
                );
            }
            if let Some(pin) = slot.oracle.pins.values().next()
                && pin.after >= 1
                && pin.after != slot.oracle.floor
                && pin.after != slot.oracle.head
            {
                Self::assert_branch_batch_matches(
                    slot,
                    &[(false, ValidSelect::All), (true, ValidSelect::All)],
                    Some(pin.after),
                );
            }
            if slot.oracle.floor > slot.oracle.birth {
                Self::assert_retired_cut_fails(slot, slot.oracle.floor - 1);
            }
        }
    }

    fn step(&mut self, rng: &mut SplitMix64, profile: StrategyProfile) -> u32 {
        self.step_depth += 1;
        let op = self.choose_op(rng, profile);
        let mut features = 0u32;
        if let Op::PutNotes { branch, .. }
        | Op::DeleteNotes { branch, .. }
        | Op::PutLedger { branch, .. }
        | Op::RetractLedger { branch, .. }
        | Op::EraseUnit { branch, .. } = op
            && !self.branches[branch].oracle.pending_ancestral_erases.is_empty()
        {
            // A member resolves every ancestor erase that it owes, in a cut of its own, before it decides a write.
            self.exec_purge_branch(branch);
        }

        match op {
            Op::PutNotes {
                branch,
                place,
                entity,
                unit,
            } => {
                features |= self.exec_put_notes(branch, place, entity, unit);
            }
            Op::DeleteNotes {
                branch,
                place,
                entity,
            } => {
                self.exec_delete_notes(branch, place, entity);
            }
            Op::PutLedger {
                branch,
                place,
                entity,
                from,
                to,
                unit,
            } => {
                features |= self.exec_put_ledger(branch, place, entity, from, to, unit);
            }
            Op::RetractLedger {
                branch,
                place,
                entity,
                from,
                to,
            } => {
                features |= self.exec_retract_ledger(branch, place, entity, from, to);
            }
            Op::ForkBranch { parent, cut } => {
                features |= self.exec_fork_branch(parent, cut);
            }
            Op::DropBranch { branch } => {
                features |= self.exec_drop_branch(branch);
            }
            Op::EraseUnit { branch, unit } => {
                features |= self.exec_erase_unit(branch, unit);
            }
            Op::PurgeBranch { branch } => {
                features |= self.exec_purge_branch(branch);
            }
            Op::PinCut { branch, cut } => {
                features |= self.exec_pin_cut(branch, cut);
            }
            Op::ReleasePin { branch } => {
                features |= self.exec_release_pin(branch);
            }
            Op::ReclaimFloor { branch, target } => {
                features |= self.exec_reclaim_floor(branch, target);
            }
            Op::HistoricalCheck { branch, cut, vt } => {
                features |= self.exec_historical_check(branch, cut, vt);
            }
        }

        if !self.fired_divergence_compound && self.branches.len() >= 3 {
            let diverged_children = self.branches[1..]
                .iter()
                .filter(|s| s.oracle.diverged_writes >= 2)
                .count();
            let any_erased = self.branches.iter().any(|s| s.oracle.closed_mask != 0);
            if diverged_children >= 2 && any_erased {
                self.fired_divergence_compound = true;
                features |= Feature::DeepMultiBranchDivergence.bit();
            }
        }

        self.active_features |= features;
        features
    }

    fn choose_op(&self, rng: &mut SplitMix64, profile: StrategyProfile) -> Op {
        let num_branches = self.branches.len();
        let branch = match profile {
            StrategyProfile::BranchAndErase
            | StrategyProfile::PurgeAndReinsert
            | StrategyProfile::DeepLifecycle => {
                if num_branches > 1 && rng.gen_bool(50, 100) {
                    1 + rng.range_usize(num_branches - 1)
                } else {
                    0
                }
            }
            StrategyProfile::PinAndReclaim => {
                if rng.gen_bool(75, 100) {
                    self.branches
                        .iter()
                        .position(|s| !s.oracle.pins.is_empty())
                        .unwrap_or(0)
                } else {
                    rng.range_usize(num_branches)
                }
            }
            _ => rng.range_usize(num_branches),
        };
        let slot = &self.branches[branch];
        let o = &slot.oracle;

        let roll = rng.range_usize(100);
        let action_kind = match profile {
            StrategyProfile::Balanced => match roll {
                0..20 => 0,   // PutLedger
                20..34 => 1,  // PutNotes
                34..44 => 2,  // RetractLedger
                44..50 => 3,  // DeleteNotes
                50..60 => 4,  // ForkBranch
                60..70 => 5,  // EraseUnit
                70..76 => 6,  // PurgeBranch
                76..84 => 7,  // PinCut
                84..89 => 8,  // ReleasePin
                89..94 => 9,  // ReclaimFloor
                94..98 => 10, // HistoricalCheck
                _ => 11,      // DropBranch
            },
            StrategyProfile::BitemporalChaos => match roll {
                0..38 => 0,   // PutLedger
                38..58 => 2,  // RetractLedger
                58..68 => 1,  // PutNotes
                68..78 => 5,  // EraseUnit
                78..85 => 7,  // PinCut
                85..91 => 9,  // ReclaimFloor
                _ => 10,      // HistoricalCheck
            },
            StrategyProfile::BranchAndErase => match roll {
                0..26 => 4,   // ForkBranch
                26..48 => 5,  // EraseUnit
                48..62 => 0,  // PutLedger
                62..74 => 1,  // PutNotes
                74..84 => 6,  // PurgeBranch
                84..94 => 10, // HistoricalCheck
                _ => 11,      // DropBranch
            },
            StrategyProfile::PinAndReclaim => match roll {
                0..26 => 7,   // PinCut
                26..50 => 9,  // ReclaimFloor
                50..72 => 8,  // ReleasePin
                72..82 => 0,  // PutLedger
                82..88 => 2,  // RetractLedger
                88..94 => 4,  // ForkBranch
                _ => 10,      // HistoricalCheck
            },
            StrategyProfile::PurgeAndReinsert => match roll {
                0..20 => 5,   // EraseUnit
                20..42 => 6,  // PurgeBranch
                42..70 => 0,  // PutLedger
                70..82 => 4,  // ForkBranch
                82..90 => 1,  // PutNotes
                _ => 10,      // HistoricalCheck
            },
            StrategyProfile::DeepLifecycle => match roll {
                0..18 => 0,   // PutLedger
                18..26 => 2,  // RetractLedger
                26..36 => 7,  // PinCut
                36..48 => 4,  // ForkBranch
                48..60 => 5,  // EraseUnit
                60..70 => 6,  // PurgeBranch
                70..78 => 8,  // ReleasePin
                78..84 => 11, // DropBranch
                84..93 => 9,  // ReclaimFloor
                _ => 10,      // HistoricalCheck
            },
        };

        match action_kind {
            0 => self.make_put_ledger_op(rng, branch),
            1 => self.make_put_notes_op(rng, branch),
            2 => self.make_retract_ledger_op(rng, branch),
            3 => Op::DeleteNotes {
                branch,
                place: rng.range_usize(NUM_PLACES) as u8,
                entity: 1 + rng.range_usize(NUM_ENTITIES as usize) as u8,
            },
            4 => {
                let parent = if num_branches > 1 && rng.gen_bool(45, 100) {
                    1 + rng.range_usize(num_branches - 1)
                } else {
                    0
                };
                let po = &self.branches[parent].oracle;
                let cut = if po.head > po.floor.max(1) && rng.gen_bool(70, 100) {
                    po.pick_retained_cut(rng, 1, true)
                } else {
                    po.head
                };
                Op::ForkBranch { parent, cut }
            }
            5 => {
                let target_branch = if num_branches > 1 && rng.gen_bool(80, 100) {
                    0
                } else {
                    branch
                };
                let bo = &self.branches[target_branch].oracle;
                let live_mask = bo.live_units_present();
                let unclosed_mask = (!bo.closed_mask) & ALL_UNITS_MASK;
                let unit = if live_mask != 0 && rng.gen_bool(90, 100) {
                    pick_bit_from_mask(rng, live_mask)
                } else if unclosed_mask != 0 && rng.gen_bool(90, 100) {
                    pick_bit_from_mask(rng, unclosed_mask)
                } else {
                    rng.range_usize(NUM_UNITS) as u8
                };
                Op::EraseUnit {
                    branch: target_branch,
                    unit,
                }
            }
            6 => {
                let pending_branch = self
                    .branches
                    .iter()
                    .enumerate()
                    .find(|(_, s)| !s.oracle.pending_ancestral_erases.is_empty())
                    .map(|(i, _)| i)
                    .unwrap_or(branch);
                Op::PurgeBranch {
                    branch: pending_branch,
                }
            }
            7 => {
                let cut = o.pick_retained_cut(rng, 1, true);
                Op::PinCut { branch, cut }
            }
            8 => Op::ReleasePin { branch },
            9 => {
                let target = if o.head > o.floor && rng.gen_bool(80, 100) {
                    o.head
                } else if o.head > o.floor {
                    o.pick_retained_cut(rng, o.floor + 1, false)
                } else {
                    o.head
                };
                Op::ReclaimFloor { branch, target }
            }
            10 => {
                let cut = if o.head > o.floor.max(1) && rng.gen_bool(80, 100) {
                    o.pick_retained_cut(rng, 1, true)
                } else {
                    o.head
                };
                let vt = (rng.range_usize(20) * 5) as i64;
                Op::HistoricalCheck { branch, cut, vt }
            }
            _ => {
                if num_branches > 1 {
                    let drop_idx = 1 + rng.range_usize(num_branches - 1);
                    Op::DropBranch { branch: drop_idx }
                } else {
                    self.make_put_ledger_op(rng, 0)
                }
            }
        }
    }

    fn make_put_notes_op(&self, rng: &mut SplitMix64, branch: usize) -> Op {
        let o = &self.branches[branch].oracle;
        let place = rng.range_usize(NUM_PLACES) as u8;
        let entity = 1 + rng.range_usize(NUM_ENTITIES as usize) as u8;
        let live_mask = o.live_units_present();
        let unclosed_mask = (!o.closed_mask) & ALL_UNITS_MASK;
        let unit = if live_mask != 0 && rng.gen_bool(40, 100) {
            pick_bit_from_mask(rng, live_mask)
        } else if unclosed_mask != 0 && rng.gen_bool(92, 100) {
            pick_bit_from_mask(rng, unclosed_mask)
        } else {
            rng.range_usize(NUM_UNITS) as u8
        };
        Op::PutNotes {
            branch,
            place,
            entity,
            unit,
        }
    }

    fn make_put_ledger_op(&self, rng: &mut SplitMix64, branch: usize) -> Op {
        let o = &self.branches[branch].oracle;
        let place = rng.range_usize(NUM_PLACES) as u8;
        let entity = 1 + rng.range_usize(NUM_ENTITIES as usize) as u8;
        let key = (place, entity);
        let unclosed_mask = (!o.closed_mask) & ALL_UNITS_MASK;
        let unit = if unclosed_mask != 0 && rng.gen_bool(92, 100) {
            pick_bit_from_mask(rng, unclosed_mask)
        } else {
            rng.range_usize(NUM_UNITS) as u8
        };

        let existing_tl = o.head_truth().ledger.get(&key);
        let meta = o.entity_meta.get(&key);
        if let Some(m) = meta
            && !m.retracted_intervals.is_empty()
            && rng.gen_bool(30, 100)
        {
            let (rf, rt) = m.retracted_intervals[rng.range_usize(m.retracted_intervals.len())];
            return Op::PutLedger {
                branch,
                place,
                entity,
                from: rf,
                to: rt,
                unit,
            };
        }
        if let Some(tl) = existing_tl
            && rng.gen_bool(45, 100)
        {
            for seg in &tl.segments {
                if let Some(p) = &seg.payload
                    && (o.closed_mask & (1u16 << p.unit_idx)) == 0
                {
                    let end = seg.to.unwrap_or(seg.from + 60);
                    if end - seg.from >= 20 {
                        let mid_from = seg.from + 5;
                        let mid_to = end - 5;
                        if mid_from < mid_to {
                            let diff_mask = unclosed_mask & !(1u16 << p.unit_idx);
                            let split_unit = if diff_mask != 0 {
                                pick_bit_from_mask(rng, diff_mask)
                            } else {
                                unit
                            };
                            return Op::PutLedger {
                                branch,
                                place,
                                entity,
                                from: mid_from,
                                to: Some(mid_to),
                                unit: split_unit,
                            };
                        }
                    }
                }
            }
        }

        let from = (rng.range_usize(6) * 10) as i64;
        let to = if rng.gen_bool(20, 100) {
            None
        } else {
            Some(from + 20 + (rng.range_usize(5) * 10) as i64)
        };
        Op::PutLedger {
            branch,
            place,
            entity,
            from,
            to,
            unit,
        }
    }

    fn make_retract_ledger_op(&self, rng: &mut SplitMix64, branch: usize) -> Op {
        let o = &self.branches[branch].oracle;
        let place = rng.range_usize(NUM_PLACES) as u8;
        let entity = 1 + rng.range_usize(NUM_ENTITIES as usize) as u8;
        if let Some(tl) = o.head_truth().ledger.get(&(place, entity)) {
            for seg in &tl.segments {
                if seg.payload.is_some() {
                    let end = seg.to.unwrap_or(seg.from + 50);
                    if end - seg.from >= 15 {
                        let from = seg.from + 5;
                        let to = (from + 10).min(end);
                        if from < to {
                            return Op::RetractLedger {
                                branch,
                                place,
                                entity,
                                from,
                                to: Some(to),
                            };
                        }
                    }
                }
            }
        }
        let from = (rng.range_usize(7) * 10) as i64;
        Op::RetractLedger {
            branch,
            place,
            entity,
            from,
            to: Some(from + 20),
        }
    }

    fn exec_put_notes(&mut self, branch: usize, place: u8, entity: u8, unit: u8) -> u32 {
        let slot = &mut self.branches[branch];
        let body = format!("n-b{}-s{}", slot.oracle.tag, slot.oracle.retry_seq + 1);
        let op = Mutation::Put {
            table: notes_table().clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: PLACES[place as usize].to_vec(), suffix: vec![entity] },
                units: BTreeSet::from([UNITS[unit as usize].to_vec()]),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(body.clone())))]),
            },
        };
        slot.oracle.retry_seq += 1;
        let next_time = slot.oracle.clock + 1;
        let req = Submit {
            blinding: None,
            database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
            retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq),
            guards: Vec::new(),

            within: None,
            ops: vec![op],
        };
        let res = slot.db.submit(
            &req,
            [4; 32],
            &DecisionScope::unrestricted(),
            Timestamp(next_time),
        );
        if (slot.oracle.closed_mask & (1u16 << unit)) != 0 {
            assert!(
                matches!(res, Err(Refusal::Erased { .. })),
                "writing with closed unit {unit} on branch {} must return Refusal::Erased, got {res:?}",
                slot.oracle.tag
            );
            assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
            return 0;
        }
        assert!(
            matches!(res, Ok(Evidence::Applied { .. })),
            "put notes must apply, got {res:?}"
        );
        slot.oracle.clock = next_time;
        let mut truth = (**slot.oracle.head_truth()).clone();
        let mut tl = truth
            .notes
            .get(&(place, entity))
            .map(|t| (**t).clone())
            .unwrap_or_default();
        tl.overwrite(
            i64::MIN,
            None,
            Some(SlicePayload {
                body,
                unit_idx: unit,
            }),
        );
        truth.notes.insert((place, entity), Arc::new(tl));
        slot.oracle.push_cut(Arc::new(truth));
        if branch > 0 {
            slot.oracle.diverged_writes += 1;
        }
        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        0
    }

    fn exec_delete_notes(&mut self, branch: usize, place: u8, entity: u8) {
        let slot = &mut self.branches[branch];
        let op = Mutation::Delete {
            table: notes_table().clone(),
            key: rtdb_schema::model::PrimaryKey { prefix: PLACES[place as usize].to_vec(), suffix: vec![entity] },
            units: BTreeSet::new(),
        };
        slot.oracle.retry_seq += 1;
        let next_time = slot.oracle.clock + 1;
        let req = Submit {
            blinding: None,
            database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
            retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq),
            guards: Vec::new(),

            within: None,
            ops: vec![op],
        };
        let res = slot.db.submit(
            &req,
            [4; 32],
            &DecisionScope::unrestricted(),
            Timestamp(next_time),
        );
        match res {
            Ok(Evidence::Applied { .. }) => {
                slot.oracle.clock = next_time;
                let mut truth = (**slot.oracle.head_truth()).clone();
                let mut tl = truth
                    .notes
                    .get(&(place, entity))
                    .map(|t| (**t).clone())
                    .unwrap_or_default();
                tl.overwrite(i64::MIN, None, None);
                truth.notes.insert((place, entity), Arc::new(tl));
                slot.oracle.push_cut(Arc::new(truth));
                if branch > 0 {
                    slot.oracle.diverged_writes += 1;
                }
            }
            Ok(Evidence::Validated { .. }) => {
                let live_exists = slot
                    .oracle
                    .head_truth()
                    .notes
                    .get(&(place, entity))
                    .is_some_and(|tl| tl.visible_slice_count(slot.oracle.closed_mask) > 0);
                assert!(
                    !live_exists,
                    "delete notes returned Validated while oracle had a live row"
                );
            }
            other => panic!("delete notes unexpected result: {other:?}"),
        }
        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
    }

    fn exec_put_ledger(
        &mut self,
        branch: usize,
        place: u8,
        entity: u8,
        from: i64,
        to: Option<i64>,
        unit: u8,
    ) -> u32 {
        let slot = &mut self.branches[branch];
        let body = format!("l-b{}-s{}", slot.oracle.tag, slot.oracle.retry_seq + 1);
        let op = Mutation::Put {
            table: ledger_table().clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: PLACES[place as usize].to_vec(), suffix: vec![entity] },
                units: BTreeSet::from([UNITS[unit as usize].to_vec()]),
                valid_from: Some(Instant::At(from)),
                valid_to: to.map(Instant::At),
                expires: None,
                columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(body.clone())))]),
            },
        };
        slot.oracle.retry_seq += 1;
        let next_time = slot.oracle.clock + 1;
        let req = Submit {
            blinding: None,
            database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
            retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq),
            guards: Vec::new(),

            within: None,
            ops: vec![op],
        };
        let res = slot.db.submit(
            &req,
            [4; 32],
            &DecisionScope::unrestricted(),
            Timestamp(next_time),
        );
        if (slot.oracle.closed_mask & (1u16 << unit)) != 0 {
            assert!(
                matches!(res, Err(Refusal::Erased { .. })),
                "put ledger with closed unit {unit} must return Refusal::Erased, got {res:?}"
            );
            assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
            return 0;
        }
        assert!(
            matches!(res, Ok(Evidence::Applied { .. })),
            "put ledger must apply, got {res:?}"
        );
        slot.oracle.clock = next_time;

        let mut features = 0u32;
        let mut truth = (**slot.oracle.head_truth()).clone();
        let mut tl = truth
            .ledger
            .get(&(place, entity))
            .map(|t| (**t).clone())
            .unwrap_or_default();
        let split_mid = tl.overwrite(
            from,
            to,
            Some(SlicePayload {
                body,
                unit_idx: unit,
            }),
        );
        truth.ledger.insert((place, entity), Arc::new(tl));
        slot.oracle.push_cut(Arc::new(truth));
        if branch > 0 {
            slot.oracle.diverged_writes += 1;
        }

        let key = (place, entity);
        let mut meta = slot.oracle.entity_meta.get(&key).cloned().unwrap_or_default();
        if split_mid {
            meta.backdated = true;
            features |= Feature::BackdatedOverwriteMidInterval.bit();
        }
        let new_vt = ValidTime { from, to };
        if meta
            .retracted_intervals
            .iter()
            .any(|&(rf, rt)| ValidTime { from: rf, to: rt }.overlaps(&new_vt))
        {
            features |= Feature::RetractThenReinsertSameVt.bit();
        }
        if meta.erased_units_on_entity != 0 {
            meta.reinserted_after_erasure = true;
            if (slot.oracle.purged_ancestral_units & meta.erased_units_on_entity) != 0 {
                let old_unit = meta.erased_units_on_entity.trailing_zeros() as u8;
                let probe_req = Submit {
                    blinding: None,
                    database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
                    retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq + 1),
                    guards: Vec::new(),

                    within: None,
                    ops: vec![Mutation::Put {
                        table: ledger_table().clone(),
                        row: PutRow {
                            key: rtdb_schema::model::PrimaryKey { prefix: PLACES[place as usize].to_vec(), suffix: vec![entity] },
                            units: BTreeSet::from([UNITS[old_unit as usize].to_vec()]),
                            valid_from: Some(Instant::At(from)),
                            valid_to: to.map(Instant::At),
                            expires: None,
                            columns: BTreeMap::from([(
                                "body".into(),
                                Term::Value(Value::Utf8("probe".into())),
                            )]),
                        },
                    }],
                };
                slot.oracle.retry_seq += 1;
                let refused = slot.db.submit(
                    &probe_req,
                    [4; 32],
                    &DecisionScope::unrestricted(),
                    Timestamp(slot.oracle.clock + 1),
                );
                assert!(
                    matches!(refused, Err(Refusal::Erased { .. })),
                    "probe write with erased unit {old_unit} must be refused"
                );
                features |= Feature::CompoundErasureReinsertDifferentUnitAfterPurge.bit();
            }
        }
        slot.oracle.entity_meta.insert(key, meta);

        if slot.oracle.lifecycle_stage == 5 && slot.oracle.closed_mask != 0 {
            slot.oracle.lifecycle_stage = 6;
            features |= Feature::CompoundDeepBranchPinPurgeReclaimCycle.bit();
        }

        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        features
    }

    fn exec_retract_ledger(
        &mut self,
        branch: usize,
        place: u8,
        entity: u8,
        from: i64,
        to: Option<i64>,
    ) -> u32 {
        let slot = &mut self.branches[branch];
        let op = Mutation::Retract {
            table: ledger_table().clone(),
            key: rtdb_schema::model::PrimaryKey { prefix: PLACES[place as usize].to_vec(), suffix: vec![entity] },
            from: Some(Instant::At(from)),
            to: to.map(Instant::At),
            units: BTreeSet::new(),
        };
        slot.oracle.retry_seq += 1;
        let next_time = slot.oracle.clock + 1;
        let req = Submit {
            blinding: None,
            database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
            retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq),
            guards: Vec::new(),

            within: None,
            ops: vec![op],
        };
        let res = slot.db.submit(
            &req,
            [4; 32],
            &DecisionScope::unrestricted(),
            Timestamp(next_time),
        );
        match res {
            Ok(Evidence::Applied { .. }) => {
                slot.oracle.clock = next_time;

                let mut truth = (**slot.oracle.head_truth()).clone();
                let mut tl = truth
                    .ledger
                    .get(&(place, entity))
                    .map(|t| (**t).clone())
                    .unwrap_or_default();
                tl.overwrite(from, to, None);
                truth.ledger.insert((place, entity), Arc::new(tl));
                slot.oracle.push_cut(Arc::new(truth));
                if branch > 0 {
                    slot.oracle.diverged_writes += 1;
                }

                let key = (place, entity);
                let mut meta = slot.oracle.entity_meta.get(&key).cloned().unwrap_or_default();
                meta.retracted = true;
                if meta.retracted_intervals.len() < 8 {
                    meta.retracted_intervals.push((from, to));
                }
                slot.oracle.entity_meta.insert(key, meta);
            }
            Ok(Evidence::Validated { .. }) => {
                let mut rows = Vec::new();
                if let Some(tl) = slot.oracle.head_truth().ledger.get(&(place, entity)) {
                    tl.visible_rows(
                        place,
                        entity,
                        slot.oracle.closed_mask,
                        ValidSelect::Overlaps(ValidTime { from, to }),
                        &mut rows,
                    );
                }
                assert!(
                    rows.is_empty(),
                    "retract ledger returned Validated while oracle had visible overlapping slices: {rows:?}"
                );
            }
            other => panic!("retract ledger unexpected result: {other:?}"),
        }

        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        0
    }

    fn exec_fork_branch(&mut self, parent: usize, cut: u64) -> u32 {
        if self.branches.len() >= MAX_BRANCHES {
            let drop_idx = (1..self.branches.len())
                .find(|&idx| idx != parent)
                .unwrap_or(1);
            if drop_idx == parent {
                return 0;
            }
            self.exec_drop_branch(drop_idx);
        }
        let parent = parent.min(self.branches.len() - 1);
        let child_tag = self.next_branch_id;
        self.next_branch_id += 1;
        let child_id = make_db_id(child_tag);

        let (child_db, child_oracle, features) = {
            let parent_slot = &self.branches[parent];
            let cut = parent_slot.oracle.nearest_retained_cut(cut, 1);
            let child_head = if cut < parent_slot.oracle.head {
                parent_slot.oracle.head + 1
            } else {
                cut
            };
            let parent_db = &parent_slot.db;
            let source = &parent_db.1[&cut];
            let mut child_db = Model::create(child_id, [8; 32]);
            child_db.0 = parent_db.0.fork_at(source, child_db.0, child_head).unwrap();
            child_db.1.insert(cut, source.clone());
            child_db.remember();
            assert_eq!(child_db.0.head().meta.inherited_through(), Version(cut));
            assert_eq!(child_db.cut().basis.position(), child_head);

            let inherited_truth = Arc::clone(&parent_slot.oracle.cuts[&cut]);
            let mut child_cuts = imbl::OrdMap::new();
            child_cuts.insert(cut, Arc::clone(&inherited_truth));
            if child_head != cut {
                child_cuts.insert(child_head, inherited_truth);
            }

            let mut features = 0u32;
            let forked_hist =
                parent_slot.oracle.head.saturating_sub(parent_slot.oracle.floor) >= 4
                    && cut < parent_slot.oracle.head;
            if forked_hist {
                features |= Feature::BranchForkAfterMultiCutHistory.bit();
            }

            let child_oracle = BranchOracle {
                id: child_id,
                tag: child_tag,
                birth: cut,
                floor: cut,
                head: child_head,
                clock: child_db.cut().system_time.0,
                retry_seq: 0,
                depth_in_lineage: parent_slot.oracle.depth_in_lineage.saturating_add(1),
                linked_parent: Some((parent, cut)),
                live_children_births: BTreeMap::new(),
                closed_mask: parent_slot.oracle.closed_mask,
                pending_ancestral_erases: Vec::new(),
                purged_ancestral_units: 0,
                pins: BTreeMap::new(),
                cuts: child_cuts,
                entity_meta: parent_slot.oracle.entity_meta.clone(),
                diverged_writes: 0,
                forked_from_historical_cut: forked_hist,
                erased_after_fork: false,
                pin_clamped_once: false,
                pin_waterfall_stage: 0,
                pin_waterfall_second_cut: None,
                observed_unpinned_cut: None,
                pin_released_for_reclaim: None,
                lifecycle_stage: parent_slot.oracle.lifecycle_stage.max(2),
            };
            (child_db, child_oracle, features)
        };

        let child_idx = self.branches.len();
        let birth_cut = child_oracle.birth;
        self.branches[parent]
            .oracle
            .live_children_births
            .insert(child_idx, birth_cut);
        if self.branches[parent].oracle.lifecycle_stage >= 1 {
            self.branches[parent].oracle.lifecycle_stage =
                self.branches[parent].oracle.lifecycle_stage.max(2);
        }
        self.branches.push(BranchSlot {
            db: child_db,
            oracle: child_oracle,
        });
        self.fired_divergence_compound = false;
        self.total_forks += 1;

        Self::assert_branch_batch_matches(
            &self.branches[child_idx],
            &[(false, ValidSelect::All), (true, ValidSelect::All)],
            None,
        );
        features
    }

    fn exec_drop_branch(&mut self, branch: usize) -> u32 {
        if branch == 0 || branch >= self.branches.len() {
            return 0;
        }
        let parent_link = self.branches[branch].oracle.linked_parent;
        if let Some((parent_idx, _)) = parent_link {
            let parent = &mut self.branches[parent_idx].oracle;
            parent.live_children_births.remove(&branch);
            if parent.lifecycle_stage >= 3 {
                parent.lifecycle_stage = parent.lifecycle_stage.max(4);
            }
        }
        self.branches.remove(branch);
        for slot in &mut self.branches {
            if let Some((p, at)) = slot.oracle.linked_parent {
                if p == branch {
                    slot.oracle.linked_parent = parent_link.map(|(gp, gp_at)| {
                        let shifted = if gp > branch { gp - 1 } else { gp };
                        (shifted, gp_at)
                    });
                } else if p > branch {
                    slot.oracle.linked_parent = Some((p - 1, at));
                }
            }
            let updated: BTreeMap<usize, u64> = slot
                .oracle
                .live_children_births
                .iter()
                .filter_map(|(&c, &at)| {
                    if c == branch {
                        None
                    } else if c > branch {
                        Some((c - 1, at))
                    } else {
                        Some((c, at))
                    }
                })
                .collect();
            slot.oracle.live_children_births = updated;
        }
        0
    }

    fn is_live_descendant(&self, candidate: usize, ancestor: usize) -> bool {
        let mut cur = candidate;
        while let Some((p, _)) = self.branches[cur].oracle.linked_parent {
            if p == ancestor {
                return true;
            }
            cur = p;
        }
        false
    }

    fn exec_erase_unit(&mut self, branch: usize, unit: u8) -> u32 {
        let already_closed = (self.branches[branch].oracle.closed_mask & (1u16 << unit)) != 0;
        let had_unit_notes_before = self.branches[branch].oracle.head_truth().has_live_unit(
            false,
            unit,
            self.branches[branch].oracle.closed_mask,
        );
        let had_unit_ledger_before = self.branches[branch].oracle.head_truth().has_live_unit(
            true,
            unit,
            self.branches[branch].oracle.closed_mask,
        );
        let had_unit_before = had_unit_notes_before || had_unit_ledger_before;

        let mut ledger_entities_with_unit = Vec::new();
        for (&key, tl) in self.branches[branch].oracle.head_truth().ledger.iter() {
            if tl.has_live_unit(unit, self.branches[branch].oracle.closed_mask) {
                ledger_entities_with_unit.push(key);
            }
        }

        let live_descendants: Vec<usize> = (0..self.branches.len())
            .filter(|&i| i != branch && self.is_live_descendant(i, branch))
            .collect();
        let child_had_unit: Vec<bool> = live_descendants
            .iter()
            .map(|&c| {
                let o = &self.branches[c].oracle;
                o.head_truth().has_live_unit(false, unit, o.closed_mask)
                    || o.head_truth().has_live_unit(true, unit, o.closed_mask)
            })
            .collect();
        let child_had_both_tables = live_descendants.iter().any(|&c| {
            let o = &self.branches[c].oracle;
            o.head_truth().has_live_unit(false, unit, o.closed_mask)
                && o.head_truth().has_live_unit(true, unit, o.closed_mask)
        });

        let multi_branch = self.branches.len() > 1;
        let has_open_ancestor = self.branches[branch].oracle.linked_parent.is_some();
        let (erase_time, erase_id, newly_created_hole_vt) = {
            let slot = &mut self.branches[branch];
            slot.oracle.retry_seq += 1;
            let next_time = slot.oracle.clock + 1;
            let req = Submit {
                blinding: None,
                database_id: LogId::of(DatabaseId(slot.oracle.id)).bytes(),
                retry_key: retry_key(slot.oracle.tag, slot.oracle.retry_seq),
                guards: Vec::new(),

                within: None,
                ops: vec![Mutation::Erase(EraseScope { scope_keys: BTreeSet::from([UNITS[unit as usize].to_vec()]) })],
            };
            let res = slot.db.submit(
                &req,
                [4; 32],
                &DecisionScope::unrestricted(),
                Timestamp(next_time),
            );
            if has_open_ancestor {
                assert_eq!(
                    res,
                    Err(Refusal::InvalidMutation { mutation: 0 }),
                    "erase on a child with an open ancestor must return InvalidMutation"
                );
                assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
                return 0;
            }
            let Evidence::Applied { erasures, .. } = res.expect("root/detached erase must apply")
            else {
                panic!("erase must return Evidence::Applied");
            };
            slot.oracle.clock = next_time;
            slot.oracle.closed_mask |= 1u16 << unit;
            let truth = Arc::clone(slot.oracle.head_truth());
            let hole_vt = if !already_closed {
                truth
                    .ledger
                    .values()
                    .find_map(|tl| tl.newly_created_erasure_hole(unit, slot.oracle.closed_mask))
            } else {
                None
            };
            slot.oracle.push_cut(truth);
            assert_eq!(slot.db.cut().basis.position(), slot.oracle.head, "an erase takes a position");
            for key in &ledger_entities_with_unit {
                let mut meta = slot.oracle.entity_meta.get(key).cloned().unwrap_or_default();
                meta.erased_units_on_entity |= 1u16 << unit;
                slot.oracle.entity_meta.insert(*key, meta);
            }
            if !live_descendants.is_empty() || multi_branch {
                slot.oracle.erased_after_fork = true;
            }
            if slot.oracle.lifecycle_stage >= 2 {
                slot.oracle.lifecycle_stage = slot.oracle.lifecycle_stage.max(3);
            }
            (next_time, erasures[0], hole_vt)
        };

        self.total_erases += 1;

        let ancestor = self.branches[branch].db.0.clone();
        for &c in &live_descendants {
            let child = &mut self.branches[c].db;
            child.0.inherit_erases(&ancestor).unwrap();
            child.remember();
            let co = &mut self.branches[c].oracle;
            co.closed_mask |= 1u16 << unit;
            co.pending_ancestral_erases.push((erase_time, 1u16 << unit));
            co.erased_after_fork = true;
            for (&key, tl) in co.head_truth().ledger.clone().iter() {
                if tl
                    .segments
                    .iter()
                    .any(|s| s.payload.as_ref().is_some_and(|p| p.unit_idx == unit))
                {
                    let mut meta = co.entity_meta.get(&key).cloned().unwrap_or_default();
                    meta.erased_units_on_entity |= 1u16 << unit;
                    co.entity_meta.insert(key, meta);
                }
            }
        }

        let issuer = &self.branches[branch].db.0;
        assert!(issuer.erase_pending(&erase_id).unwrap());
        let closed = rtdb_history::replication::observation::unit_id(UNITS[unit as usize]);
        assert!(ancestor.head().snapshot().lineage_erasures().closes_in_memory(&closed));
        for &child in &live_descendants {
            assert!(self.branches[child].db.0.head().snapshot().lineage_erasures().closes_in_memory(&closed));
        }

        if let Some(hole_vt) = newly_created_hole_vt {
            Self::assert_branch_batch_matches(
                &self.branches[branch],
                &[
                    (false, ValidSelect::All),
                    (true, ValidSelect::All),
                    (true, ValidSelect::At(hole_vt)),
                ],
                None,
            );
        } else {
            Self::assert_branch_batch_matches(
                &self.branches[branch],
                &[(false, ValidSelect::All), (true, ValidSelect::All)],
                None,
            );
        }
        for &c in &live_descendants {
            Self::assert_branch_batch_matches(
                &self.branches[c],
                &[(false, ValidSelect::All), (true, ValidSelect::All)],
                None,
            );
        }

        let mut features = 0u32;
        if self.branches.len() > 1 && !already_closed {
            features |= Feature::ErasureAfterBranchFork.bit();
        }
        if newly_created_hole_vt.is_some() {
            features |= Feature::CompoundTripleSplitWithPartialErasure.bit();
        }
        if had_unit_before && child_had_unit.iter().any(|&had| had) {
            features |= Feature::ErasedUnitHiddenOnChildAndParent.bit();
        }
        if had_unit_notes_before && had_unit_ledger_before && child_had_both_tables {
            features |= Feature::CompoundCrossTableErasureAtomicMask.bit();
        }
        let grandchild_had_unit = live_descendants
            .iter()
            .zip(child_had_unit.iter())
            .any(|(&c, &had)| had && self.branches[c].oracle.depth_in_lineage >= 2);
        if grandchild_had_unit && had_unit_before {
            features |= Feature::CompoundNestedGrandchildLineageErasure.bit();
        }
        features
    }

    fn exec_purge_branch(&mut self, branch: usize) -> u32 {
        let slot = &mut self.branches[branch];
        let max_pending_time = slot
            .oracle
            .pending_ancestral_erases
            .iter()
            .map(|&(t, _)| t)
            .max();
        let observed = max_pending_time
            .map_or(slot.oracle.clock + 1, |mt| slot.oracle.clock.max(mt) + 1);

        let had_due = slot
            .oracle
            .pending_ancestral_erases
            .iter()
            .any(|&(t, _)| t <= observed);
        if had_due {
            let masks = slot.db.0.head().snapshot().lineage_erasures();
            let last = masks.closed_units().count();
            assert!(last > 0);
            let next = slot.db.cut().basis.position() + 1;
            let cut = rtdb_storage_encoding::coord::TimedCut {
                basis: rtdb_storage_encoding::coord::Cut::new(slot.oracle.id, next), system_time: Timestamp(observed),
            };
            let census = slot.db.0.head().census_for_lineage_masks(cut.system_time, masks).unwrap();
            let meta = slot.db.0.head().meta.advance(cut).unwrap();
            let sources = slot.db.0.head().meta.ancestors().iter().map(|ancestor| ancestor.database_id)
                .filter_map(|id| masks.ancestor_read_through_entry(id).map(|at| (id, at))).collect::<Vec<_>>();
            let head = slot.db.0.head().clone().with_meta(meta.into()).with_folded_lineage_mask(Version(next), &sources, census);
            slot.db.install(head, cut);
            let mut purged_mask = 0u16;
            slot.oracle.pending_ancestral_erases.retain(|&(t, mask)| {
                if t <= observed {
                    purged_mask |= mask;
                    false
                } else {
                    true
                }
            });
            slot.oracle.purged_ancestral_units |= purged_mask;
            slot.oracle.clock = observed;
            let truth = Arc::clone(slot.oracle.head_truth());
            slot.oracle.push_cut(truth);
            if slot.oracle.lifecycle_stage >= 3 {
                slot.oracle.lifecycle_stage = slot.oracle.lifecycle_stage.max(4);
            }
            self.total_purges += 1;
        }
        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        0
    }

    fn exec_pin_cut(&mut self, branch: usize, cut: u64) -> u32 {
        let pin_id = self.next_pin_id;
        let slot = &mut self.branches[branch];
        if slot.oracle.pins.len() >= MAX_PINS_PER_BRANCH {
            return 0;
        }
        let target = slot.oracle.nearest_retained_cut(cut, 1);
        let next_time = slot.oracle.clock + 1;
        let req = FeedPinRequest {
            database: DatabaseId(slot.oracle.id),
            client_id: pin_id,
            after: Version(target),
            until: Timestamp(next_time + 1_000_000_000),
            class: PinClass::Read,
        };
        let pin = slot.db.0.plan_pin(&req, &feed_pin_name(b"vopr", pin_id), PinTerms::default()).unwrap().unwrap();
        let entry = rtdb_history::Entry::single(&pin).unwrap();
        slot.db.0.register(Timestamp(next_time), &rtdb_storage_encoding::schema::Schema::encode(&entry).unwrap()).unwrap();
        slot.db.remember();
        self.next_pin_id += 1;
        slot.oracle.clock = next_time;
        let truth = Arc::clone(slot.oracle.head_truth());
        slot.oracle.push_cut(truth);
        slot.oracle.pins.insert(
            pin_id,
            PinRecord {
                after: target,
                clamped_reclaim: false,
            },
        );
        if slot.oracle.head - slot.oracle.floor >= 2 {
            slot.oracle.lifecycle_stage = slot.oracle.lifecycle_stage.max(1);
        }
        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        0
    }

    fn exec_release_pin(&mut self, branch: usize) -> u32 {
        let slot = &mut self.branches[branch];
        // Release the lowest-cut pin first so multi-pin waterfalls step cleanly from P1 -> P2 -> head.
        let Some((&pin_id, _)) = slot
            .oracle
            .pins
            .iter()
            .min_by_key(|&(&id, rec)| (rec.after, id))
        else {
            return 0;
        };
        let next_time = slot.oracle.clock + 1;
        let release = HistoryPinReleased { name: feed_pin_name(b"vopr", pin_id) };
        let entry = rtdb_history::Entry::single(&release).unwrap();
        slot.db.0.register(Timestamp(next_time), &rtdb_storage_encoding::schema::Schema::encode(&entry).unwrap()).unwrap();
        slot.db.remember();
        slot.oracle.clock = next_time;
        let truth = Arc::clone(slot.oracle.head_truth());
        slot.oracle.push_cut(truth);
        let removed = slot.oracle.pins.remove(&pin_id).unwrap();
        if removed.clamped_reclaim {
            slot.oracle.pin_released_for_reclaim = Some(removed.after);
        }
        if slot.oracle.pin_waterfall_stage == 2
            && slot.oracle.pin_waterfall_second_cut == Some(removed.after)
        {
            slot.oracle.pin_waterfall_stage = 3;
        }
        if slot.oracle.lifecycle_stage >= 3 {
            slot.oracle.lifecycle_stage = slot.oracle.lifecycle_stage.max(4);
        }
        assert_eq!(slot.db.cut().basis.position(), slot.oracle.head);
        0
    }

    fn exec_reclaim_floor(&mut self, branch: usize, target: u64) -> u32 {
        let owner = self.branches[branch].db.0.id().0;
        let birth = self.branches.iter().filter_map(|slot| {
            let parent = slot.db.0.head().meta.ancestors().first()?;
            (parent.database_id == owner && slot.oracle.linked_parent.is_some()).then_some(parent.forked_at)
        }).min();
        let slot = &mut self.branches[branch];
        let requested = slot.oracle.nearest_retained_cut(target, 0);
        let old_floor = slot.oracle.floor;
        let expected_floor = slot.oracle.expected_floor(requested);
        let min_pin = slot.oracle.min_pin_cut();
        let distinct_pins = slot.oracle.distinct_pin_cuts();

        let returned = slot.db.0.plan_floor(Version(requested), birth).expect("reclaim <= head must succeed");
        if returned.floor.basis.version() > slot.db.0.retained_floor() {
            let section = Framed::encode(&HistoryFloorRaised {
                position: returned.floor.basis.version(), time: returned.floor.system_time.0,
            }).unwrap();
            slot.db.0.state.fold_control(|head| head.fold_control(&section, head.head().basis.position())).unwrap();
            slot.db.remember();
        }
        use rtdb_history::history_pin::{FloorClamp, FloorHolder};
        let expected = (expected_floor < requested).then(|| FloorClamp {
            at: expected_floor,
            holder: if min_pin == Some(expected_floor) { FloorHolder::Hold } else { FloorHolder::ForkBirth },
        });
        assert_eq!(returned.clamp, expected);
        assert_eq!(
            returned.floor.basis.position(),
            expected_floor,
            "reclaim floor mismatch on branch {} (requested={requested}, old={old_floor}, min_pin={min_pin:?})",
            slot.oracle.tag
        );
        slot.oracle.floor = expected_floor;
        if expected_floor > old_floor {
            let expired: Vec<u64> = slot
                .oracle
                .cuts
                .range(..expected_floor)
                .map(|(&k, _)| k)
                .collect();
            for k in expired {
                slot.oracle.cuts.remove(&k);
            }
            self.total_reclaims += 1;
        }

        let mut features = 0u32;

        if let Some(pin_cut) = min_pin
            && pin_cut < requested
            && expected_floor <= pin_cut
        {
            slot.oracle.pin_clamped_once = true;
            for pin in slot.oracle.pins.values_mut() {
                if pin.after == pin_cut {
                    pin.clamped_reclaim = true;
                }
            }
            if pin_cut >= 1 {
                Self::assert_branch_batch_matches(
                    slot,
                    &[(false, ValidSelect::All), (true, ValidSelect::All)],
                    Some(pin_cut),
                );
            }
            features |= Feature::PinProtectsCutAcrossFloorAdvance.bit();

            // Two-tier pin waterfall stage 0 -> 1 -> 2 (never clobber an in-flight waterfall):
            if slot.oracle.pin_waterfall_stage == 0
                && distinct_pins.len() >= 2
                && distinct_pins[0] == pin_cut
                && distinct_pins[1] < requested
            {
                slot.oracle.pin_waterfall_stage = 1;
                slot.oracle.pin_waterfall_second_cut = Some(distinct_pins[1]);
            } else if slot.oracle.pin_waterfall_stage == 1
                && slot.oracle.pin_waterfall_second_cut == Some(pin_cut)
                && expected_floor > old_floor
            {
                slot.oracle.pin_waterfall_stage = 2;
            }
        }

        if let Some(prev_cut) = slot.oracle.observed_unpinned_cut
            && expected_floor > prev_cut
        {
            Self::assert_retired_cut_fails(slot, prev_cut);
            slot.oracle.observed_unpinned_cut = None;
            features |= Feature::UnpinnedCutReadableBeforeFloorAdvance.bit();
        }

        if let Some(released_cut) = slot.oracle.pin_released_for_reclaim
            && expected_floor > released_cut
        {
            Self::assert_retired_cut_fails(slot, released_cut);
            slot.oracle.pin_released_for_reclaim = None;
            features |= Feature::PinReleaseThenReclaimBoundary.bit();
        }

        // Two-tier pin waterfall completion: P1 retired while P2 held, then P2 released & retired!
        if slot.oracle.pin_waterfall_stage == 3
            && let Some(p2) = slot.oracle.pin_waterfall_second_cut
            && expected_floor > p2
        {
            Self::assert_retired_cut_fails(slot, p2);
            slot.oracle.pin_waterfall_stage = 0;
            slot.oracle.pin_waterfall_second_cut = None;
            features |= Feature::CompoundDualPinWaterfallReclaimBoundary.bit();
        }

        if slot.oracle.lifecycle_stage >= 4 && expected_floor > old_floor {
            slot.oracle.lifecycle_stage = 5;
        }

        if expected_floor > slot.oracle.birth {
            Self::assert_retired_cut_fails(slot, expected_floor - 1);
        }
        features
    }

    fn exec_historical_check(&mut self, branch: usize, cut: u64, vt: i64) -> u32 {
        let multi_branch = self.branches.len() > 1;
        let slot = &mut self.branches[branch];
        let cut = slot.oracle.nearest_retained_cut(cut, 1);
        Self::assert_branch_batch_matches(
            slot,
            &[
                (false, ValidSelect::All),
                (true, ValidSelect::All),
                (true, ValidSelect::At(vt)),
            ],
            Some(cut),
        );

        let mut features = 0u32;
        if cut < slot.oracle.head
            && slot.oracle.pins.is_empty()
            && slot.oracle.live_children_births.is_empty()
        {
            slot.oracle.observed_unpinned_cut = Some(cut);
        }

        if cut < slot.oracle.head {
            let hist_rows = slot.oracle.cuts[&cut].query_table(
                true,
                slot.oracle.closed_mask,
                ValidSelect::All,
            );
            let head_rows = slot.oracle.head_truth().query_table(
                true,
                slot.oracle.closed_mask,
                ValidSelect::All,
            );
            let differs = hist_rows != head_rows;

            let hist_cut_had_erased_unit = (0..NUM_UNITS).any(|u| {
                (slot.oracle.closed_mask & (1u16 << u)) != 0
                    && (slot.oracle.cuts[&cut].has_live_unit(false, u as u8, 0)
                        || slot.oracle.cuts[&cut].has_live_unit(true, u as u8, 0))
            });

            if differs
                && hist_cut_had_erased_unit
                && (multi_branch
                    || slot.oracle.forked_from_historical_cut
                    || slot.oracle.erased_after_fork)
            {
                features |= Feature::CompoundBranchErasureAndHistoricalRead.bit();
            }

            if differs
                && slot.oracle.pin_clamped_once
                && !slot.oracle.pins.is_empty()
                && slot
                    .oracle
                    .entity_meta
                    .values()
                    .any(|m| m.backdated && m.retracted)
            {
                features |= Feature::CompoundPinFloorRetractAndBackdate.bit();
            }

            if differs
                && slot.oracle.closed_mask != 0
                && slot.oracle.entity_meta.values().any(|m| {
                    m.backdated
                        && m.retracted
                        && m.erased_units_on_entity != 0
                        && m.reinserted_after_erasure
                })
            {
                features |= Feature::CompoundRetractEraseReinsertHistoricalDiff.bit();
            }
        }
        features
    }
}

#[derive(Clone, Copy, Debug)]
enum Op {
    PutNotes {
        branch: usize,
        place: u8,
        entity: u8,
        unit: u8,
    },
    DeleteNotes {
        branch: usize,
        place: u8,
        entity: u8,
    },
    PutLedger {
        branch: usize,
        place: u8,
        entity: u8,
        from: i64,
        to: Option<i64>,
        unit: u8,
    },
    RetractLedger {
        branch: usize,
        place: u8,
        entity: u8,
        from: i64,
        to: Option<i64>,
    },
    ForkBranch {
        parent: usize,
        cut: u64,
    },
    DropBranch {
        branch: usize,
    },
    EraseUnit {
        branch: usize,
        unit: u8,
    },
    PurgeBranch {
        branch: usize,
    },
    PinCut {
        branch: usize,
        cut: u64,
    },
    ReleasePin {
        branch: usize,
    },
    ReclaimFloor {
        branch: usize,
        target: u64,
    },
    HistoricalCheck {
        branch: usize,
        cut: u64,
        vt: i64,
    },
}

fn make_db_id(tag: u64) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(b"rtdbvopr");
    id[8..].copy_from_slice(&tag.to_be_bytes());
    id
}

fn pick_bit_from_mask(rng: &mut SplitMix64, mask: u16) -> u8 {
    let count = mask.count_ones() as usize;
    let target = rng.range_usize(count);
    let mut seen = 0usize;
    for bit in 0..16u8 {
        if (mask & (1u16 << bit)) != 0 {
            if seen == target {
                return bit;
            }
            seen += 1;
        }
    }
    unreachable!("non-zero mask must contain a set bit")
}

fn canonicalize_row(mut row: Row) -> CanonicalRow {
    let place_idx = PLACES
        .iter()
        .position(|p| *p == row.key.prefix.as_slice())
        .expect("known place") as u8;
    let entity_id = row.key.suffix[0];
    let Value::Utf8(body) = row.columns.remove("body").expect("body column") else {
        panic!("expected Utf8 body");
    };
    (place_idx, entity_id, row.valid.from, row.valid.to, body)
}

struct FrontierEntry {
    universe: Arc<Universe>,
    semantic_hash: u64,
    feature_mask: u32,
    precursor_mask: u32,
    progress: u32,
    step_depth: u32,
    tree_depth: u32,
    novelty_bonus: f64,
    lineage: BranchLineage,
    visits: u32,
}

fn mutation_to_profile(mutation: FaultMutation, rng: &mut SplitMix64) -> StrategyProfile {
    match mutation {
        FaultMutation::CrashBeforeFsync => StrategyProfile::BranchAndErase,
        FaultMutation::DropCommitAck => StrategyProfile::PurgeAndReinsert,
        FaultMutation::DelayQuorumPastLease => StrategyProfile::PinAndReclaim,
        FaultMutation::PartitionDuringRepair => StrategyProfile::BranchAndErase,
        FaultMutation::BitflipUnflushedTail => StrategyProfile::BitemporalChaos,
        FaultMutation::FlipBuggifySite => StrategyProfile::DeepLifecycle,
        FaultMutation::RandomDiverge => ALL_PROFILES[rng.range_usize(ALL_PROFILES.len())],
    }
}

fn record_universe_extremities(
    tracker: &mut ExtremityTracker,
    universe: &Universe,
    tree_depth: u32,
) -> f64 {
    let max_pins = universe
        .branches
        .iter()
        .map(|b| b.oracle.pins.len() as i64)
        .max()
        .unwrap_or(0);
    let max_tombstones = universe
        .branches
        .iter()
        .map(|b| {
            (b.oracle.closed_mask.count_ones() as i64)
                + (b.oracle.pending_ancestral_erases.len() as i64)
                + (b.oracle.purged_ancestral_units.count_ones() as i64)
        })
        .max()
        .unwrap_or(0);
    let max_lineage_depth = universe
        .branches
        .iter()
        .map(|b| b.oracle.depth_in_lineage as i64)
        .max()
        .unwrap_or(0);
    let max_retries = universe
        .branches
        .iter()
        .map(|b| b.oracle.retry_seq as i64)
        .max()
        .unwrap_or(0);
    let max_history_span = universe
        .branches
        .iter()
        .map(|b| b.oracle.head.saturating_sub(b.oracle.floor) as i64)
        .max()
        .unwrap_or(0);

    let mut novelty = 0.0;
    novelty += tracker.record_max(METRIC_MAX_BRANCH_DEPTH, i64::from(tree_depth));
    novelty += tracker.record_max(METRIC_MAX_PINNED_CUTS, max_pins);
    novelty += tracker.record_max(METRIC_MAX_UNCOLLECTED_TOMBSTONES, max_tombstones);
    novelty += tracker.record_max(METRIC_MAX_RETRIES, max_retries);
    novelty += tracker.record_max("max_lineage_depth", max_lineage_depth);
    novelty += tracker.record_max("max_history_span", max_history_span);
    novelty
}

fn universe_location_id(universe: &Universe, mutation_tag: u32, step_features: u32) -> u32 {
    let mut h = 0x811c_9dc5u32;
    let mix = |acc: &mut u32, v: u32| {
        *acc ^= v;
        *acc = acc.wrapping_mul(0x0100_0193);
    };
    mix(&mut h, mutation_tag);
    mix(&mut h, step_features);
    mix(&mut h, universe.branches.len() as u32);
    mix(&mut h, universe.stage_progress().min(63));
    if let Some(slot) = universe.branches.first() {
        mix(&mut h, slot.oracle.pins.len() as u32);
        mix(&mut h, slot.oracle.closed_mask.count_ones());
        mix(&mut h, u32::from(slot.oracle.pin_waterfall_stage));
        mix(&mut h, u32::from(slot.oracle.lifecycle_stage));
    }
    h
}

fn frontier_score_fields(
    feature_mask: u32,
    precursor_mask: u32,
    progress: u32,
    tree_depth: u32,
    novelty_bonus: f64,
    state_weight: f64,
    visits: u32,
    freq: &[u64; FEATURE_COUNT],
) -> f64 {
    let mut score =
        (progress as f64) * 0.08 + novelty_bonus.max(0.0).ln_1p() * 1.5 + state_weight * 0.75;
    // Encourage recursive tree climbing across depths 1 -> 4+ while keeping novelty primary.
    score += (tree_depth as f64) * 0.45;
    for (idx, &count) in freq.iter().enumerate() {
        let bit = 1u32 << idx;
        if (feature_mask & bit) != 0 {
            let weight = if idx >= RARE_COMPOUND_START { 6.0 } else { 1.0 };
            score += weight / (count.max(1) as f64);
        }
        if (precursor_mask & bit) != 0 {
            score += 4.5 / ((count + 1) as f64);
        }
    }
    let dedup_factor = 0.25 + 0.75 * state_weight;
    (score * dedup_factor) / (1.0 + 1.25 * (visits as f64))
}

fn frontier_score(
    entry: &FrontierEntry,
    freq: &[u64; FEATURE_COUNT],
    deduper: &StateDeduper,
) -> f64 {
    frontier_score_fields(
        entry.feature_mask,
        entry.precursor_mask,
        entry.progress,
        entry.tree_depth,
        entry.novelty_bonus,
        deduper.weight_for(entry.semantic_hash),
        entry.visits,
        freq,
    )
}

#[derive(Clone, Debug)]
struct RunStats {
    steps: usize,
    branches_explored: usize,
    cow_forks: usize,
    total_fork_dur: Duration,
    median_fork_us: f64,
    wall_dur: Duration,
    feature_freqs: [u64; FEATURE_COUNT],
    final_state_hash: u64,
    max_tree_depth_reached: u32,
    depth_histogram: [usize; 8],
    covered_edges: usize,
    covered_buckets: usize,
    edge_digest: u64,
    unique_semantic_states: u64,
    suppressed_duplicate_states: u64,
    state_deduper_digest: u64,
    extremity_watermarks: BTreeMap<String, i64>,
}

impl RunStats {
    fn unique_features(&self) -> usize {
        self.feature_freqs.iter().filter(|&&c| c > 0).count()
    }

    fn rare_compound_hits(&self) -> u64 {
        self.feature_freqs[RARE_COMPOUND_START..].iter().sum()
    }

    fn mean_fork_us(&self) -> f64 {
        if self.cow_forks == 0 {
            0.0
        } else {
            (self.total_fork_dur.as_secs_f64() * 1e6) / (self.cow_forks as f64)
        }
    }
}

fn record_features(freq: &mut [u64; FEATURE_COUNT], mask: u32) -> bool {
    let mut hit_new = false;
    let mut bits = mask;
    while bits != 0 {
        let idx = bits.trailing_zeros() as usize;
        if freq[idx] == 0 {
            hit_new = true;
        }
        freq[idx] += 1;
        bits &= bits - 1;
    }
    hit_new
}

#[allow(clippy::too_many_arguments)]
fn maybe_insert_frontier(
    frontier: &mut Vec<FrontierEntry>,
    universe: &Universe,
    semantic_hash: u64,
    state_nov: StateNovelty,
    deduper: &StateDeduper,
    step_features: u32,
    hit_new: bool,
    tree_depth: u32,
    max_tree_depth: u32,
    novelty_bonus: f64,
    lineage: BranchLineage,
    freq: &[u64; FEATURE_COUNT],
    cow_forks: &mut usize,
    total_fork_dur: &mut Duration,
    fork_samples_ns: &mut Vec<u64>,
) {
    if universe.step_depth > MAX_FRONTIER_DEPTH || tree_depth > max_tree_depth {
        return;
    }
    // Suppress structurally-identical duplicate frontiers once past `max_visits_per_state`
    // (unless a brand-new coverage feature fired or this unlocks a deeper frontier tier).
    let has_deeper_slot = frontier.iter().all(|e| e.tree_depth < tree_depth);
    if state_nov.skip_frontier && !hit_new && !has_deeper_slot {
        return;
    }
    let mask = universe.active_features | step_features;
    let precursor_mask = universe.precursor_mask();
    let progress = universe.stage_progress();
    if mask == 0 && precursor_mask == 0 && novelty_bonus <= 0.0 && !state_nov.is_new {
        return;
    }
    let candidate_score = frontier_score_fields(
        mask,
        precursor_mask,
        progress,
        tree_depth,
        novelty_bonus,
        state_nov.weight,
        0,
        freq,
    );
    let should_insert = if hit_new || has_deeper_slot || frontier.len() < MAX_FRONTIER {
        true
    } else {
        let min_existing = frontier
            .iter()
            .map(|e| frontier_score(e, freq, deduper))
            .fold(f64::INFINITY, f64::min);
        candidate_score > min_existing * 1.01
    };
    if !should_insert {
        return;
    }

    let (snap, dur, n_forks) = universe.fork_snapshot();
    *cow_forks += n_forks;
    *total_fork_dur += dur;
    if n_forks > 0 {
        fork_samples_ns.push((dur.as_nanos() as u64) / (n_forks as u64));
    }
    let entry = FrontierEntry {
        step_depth: snap.step_depth,
        tree_depth,
        novelty_bonus,
        lineage,
        precursor_mask,
        progress,
        universe: Arc::new(snap),
        semantic_hash,
        feature_mask: mask,
        visits: 0,
    };

    if frontier.len() < MAX_FRONTIER {
        frontier.push(entry);
    } else {
        let mut precursor_counts = [0u32; FEATURE_COUNT];
        for e in frontier.iter() {
            let mut bits = e.precursor_mask;
            while bits != 0 {
                let idx = bits.trailing_zeros() as usize;
                precursor_counts[idx] += 1;
                bits &= bits - 1;
            }
        }
        let is_unique_rare_holder = |e: &FrontierEntry| -> bool {
            let mut bits = e.precursor_mask >> RARE_COMPOUND_START;
            let mut idx = RARE_COMPOUND_START;
            while bits != 0 {
                if (bits & 1) != 0 && precursor_counts[idx] == 1 && freq[idx] < 20 {
                    return true;
                }
                bits >>= 1;
                idx += 1;
            }
            false
        };
        let worst_idx = frontier
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                let pa = is_unique_rare_holder(a);
                let pb = is_unique_rare_holder(b);
                pa.cmp(&pb).then_with(|| {
                    let sa = frontier_score(a, freq, deduper);
                    let sb = frontier_score(b, freq, deduper);
                    sa.total_cmp(&sb).then_with(|| b.step_depth.cmp(&a.step_depth))
                })
            })
            .map(|(i, _)| i)
            .unwrap();
        frontier[worst_idx] = entry;
    }
}

fn run_linear_search(master_seed: u64, budget_steps: usize) -> RunStats {
    let host = rtdb_effects::system::monotonic();
    let start = host.now();
    let mut freq = [0u64; FEATURE_COUNT];
    let mut global_edges = EdgeBitmap::new();
    let mut extremities = ExtremityTracker::new();
    let mut state_deduper = StateDeduper::new();
    let mut steps_done = 0usize;
    let mut trajectories = 0usize;
    let mut state_hash = 0xcbf2_9ce4_8422_2325u64;

    while steps_done < budget_steps {
        let traj_seed = fnv_mix(master_seed, (trajectories as u64).wrapping_add(1));
        let mut rng = SplitMix64::new(traj_seed);
        let mut universe = Universe::new();
        let profile = ALL_PROFILES[trajectories % ALL_PROFILES.len()];
        let run_len = LINEAR_TRAJECTORY_LEN.min(budget_steps - steps_done);
        let mut branch_edges = EdgeBitmap::new();
        let mut prev_loc = 0u32;

        for local_step in 0..run_len {
            let active_profile = if local_step % 16 == 0 && local_step > 0 {
                ALL_PROFILES[rng.range_usize(ALL_PROFILES.len())]
            } else {
                profile
            };
            let step_features = universe.step(&mut rng, active_profile);
            record_features(&mut freq, step_features);
            let cur_loc = universe_location_id(&universe, 0, step_features);
            branch_edges.record_transition(prev_loc, cur_loc);
            prev_loc = cur_loc;
            let _ = state_deduper.observe(universe.semantic_state_hash());
            steps_done += 1;
            if (local_step + 1) % CHILD_BURST_STEPS == 0 {
                universe.verify_all_invariants(&mut rng);
            }
        }
        universe.verify_all_invariants(&mut rng);
        let _ = global_edges.merge_and_score(&branch_edges);
        let _ = record_universe_extremities(&mut extremities, &universe, 0);
        state_hash = fnv_mix(state_hash, universe.state_hash());
        trajectories += 1;
    }

    RunStats {
        steps: steps_done,
        branches_explored: trajectories,
        cow_forks: 0,
        total_fork_dur: Duration::ZERO,
        median_fork_us: 0.0,
        wall_dur: host.now().duration_since(start),
        feature_freqs: freq,
        final_state_hash: state_hash,
        max_tree_depth_reached: 0,
        depth_histogram: [trajectories, 0, 0, 0, 0, 0, 0, 0],
        covered_edges: global_edges.covered_edges(),
        covered_buckets: global_edges.covered_buckets(),
        edge_digest: global_edges.digest(),
        unique_semantic_states: state_deduper.unique_states(),
        suppressed_duplicate_states: state_deduper.suppressed_duplicates(),
        state_deduper_digest: state_deduper.digest(),
        extremity_watermarks: extremities.max_watermarks().clone(),
    }
}

fn run_cow_tree_explorer_with_options(
    master_seed: u64,
    budget_steps: usize,
    max_tree_depth: u32,
    frontier_file: Option<&std::path::Path>,
) -> RunStats {
    let host = rtdb_effects::system::monotonic();
    let start = host.now();
    let mut freq = [0u64; FEATURE_COUNT];
    let mut global_edges = EdgeBitmap::new();
    let mut extremities = ExtremityTracker::new();
    let mut state_deduper = StateDeduper::new();
    let mut frontier: Vec<FrontierEntry> = Vec::with_capacity(MAX_FRONTIER);
    let mut steps_done = 0usize;
    let mut branches_explored = 0usize;
    let mut cow_forks = 0usize;
    let mut total_fork_dur = Duration::ZERO;
    let mut fork_samples_ns: Vec<u64> = Vec::with_capacity(2048);
    let mut state_hash = 0xcbf2_9ce4_8422_2325u64;
    let mut max_tree_depth_reached = 0u32;
    let mut depth_histogram = [0usize; 8];

    // Optional warm-start from a persistent JSON frontier corpus.
    let imported_corpus = frontier_file
        .and_then(|p| p.exists().then(|| FrontierCorpus::load_from_path(p).ok()).flatten())
        .unwrap_or_else(FrontierCorpus::new);
    for rec in imported_corpus.records_for_suite("vopr_tree").into_iter().take(4) {
        if steps_done >= budget_steps / 8 {
            break;
        }
        let mut universe = Universe::new();
        let mut rng = SplitMix64::new(rec.lineage.root_seed);
        let mut branch_edges = EdgeBitmap::new();
        let mut prev_loc = 0u32;
        let mut features_acc = 0u32;
        let mut hit_new = false;
        let seed_steps = 16.min(budget_steps - steps_done);
        for _ in 0..seed_steps {
            let sf = universe.step(&mut rng, StrategyProfile::Balanced);
            hit_new |= record_features(&mut freq, sf);
            features_acc |= sf;
            let cur_loc = universe_location_id(&universe, 0, sf);
            branch_edges.record_transition(prev_loc, cur_loc);
            prev_loc = cur_loc;
            steps_done += 1;
        }
        for step in &rec.lineage.steps {
            if steps_done >= budget_steps {
                break;
            }
            let mut step_rng = SplitMix64::new(step.child_seed);
            let profile = mutation_to_profile(step.mutation, &mut step_rng);
            let burst = CHILD_BURST_STEPS.min(budget_steps - steps_done);
            for _ in 0..burst {
                let sf = universe.step(&mut step_rng, profile);
                hit_new |= record_features(&mut freq, sf);
                features_acc |= sf;
                let cur_loc = universe_location_id(&universe, step.mutation.tag(), sf);
                branch_edges.record_transition(prev_loc, cur_loc);
                prev_loc = cur_loc;
                steps_done += 1;
            }
        }
        universe.verify_all_invariants(&mut rng);
        let edge_nov = global_edges.merge_and_score(&branch_edges);
        let ext_nov = record_universe_extremities(&mut extremities, &universe, rec.depth.min(max_tree_depth));
        let semantic_hash = universe.semantic_state_hash();
        let state_nov = state_deduper.observe(semantic_hash);
        state_hash = fnv_mix(state_hash, universe.state_hash());
        branches_explored += 1;
        let clamped_depth = rec.depth.min(max_tree_depth);
        max_tree_depth_reached = max_tree_depth_reached.max(clamped_depth);
        depth_histogram[(clamped_depth as usize).min(7)] += 1;
        maybe_insert_frontier(
            &mut frontier,
            &universe,
            semantic_hash,
            state_nov,
            &state_deduper,
            features_acc,
            hit_new || edge_nov.is_novel() || ext_nov > 0.0,
            clamped_depth,
            max_tree_depth,
            edge_nov.score + ext_nov,
            rec.lineage.clone(),
            &freq,
            &mut cow_forks,
            &mut total_fork_dur,
            &mut fork_samples_ns,
        );
    }

    // Phase 1: Root seeding (~8% of budget) to discover initial Depth-0 checkpoints.
    let seed_budget = (budget_steps / 12).clamp(80, 800).min(budget_steps);
    let mut root_idx = 0usize;
    while steps_done < seed_budget {
        let root_seed = fnv_mix(master_seed ^ 0x5eed_0001, (root_idx as u64) + 1);
        let mut rng = SplitMix64::new(root_seed);
        let mut universe = Universe::new();
        let run_len = 56.min(seed_budget - steps_done);
        let profile = ALL_PROFILES[root_idx % ALL_PROFILES.len()];
        let mut branch_edges = EdgeBitmap::new();
        let mut prev_loc = 0u32;
        if sancov_is_compiled() {
            sancov_reset();
        }

        for local_step in 0..run_len {
            let active_profile = if local_step % 14 == 0 && local_step > 0 {
                ALL_PROFILES[rng.range_usize(ALL_PROFILES.len())]
            } else {
                profile
            };
            let step_features = universe.step(&mut rng, active_profile);
            let hit_new = record_features(&mut freq, step_features);
            let cur_loc = universe_location_id(&universe, 0, step_features);
            branch_edges.record_transition(prev_loc, cur_loc);
            prev_loc = cur_loc;
            let semantic_hash = universe.semantic_state_hash();
            let state_nov = state_deduper.observe(semantic_hash);
            steps_done += 1;
            if step_features != 0 || state_nov.is_new || (local_step + 1) % 10 == 0 {
                let edge_nov = global_edges.merge_and_score(&branch_edges);
                let ext_nov = record_universe_extremities(&mut extremities, &universe, 0);
                maybe_insert_frontier(
                    &mut frontier,
                    &universe,
                    semantic_hash,
                    state_nov,
                    &state_deduper,
                    step_features,
                    hit_new || edge_nov.is_novel() || ext_nov > 0.0,
                    0,
                    max_tree_depth,
                    edge_nov.score + ext_nov,
                    BranchLineage::root(root_seed),
                    &freq,
                    &mut cow_forks,
                    &mut total_fork_dur,
                    &mut fork_samples_ns,
                );
            }
        }
        universe.verify_all_invariants(&mut rng);
        if sancov_is_compiled() {
            sancov_snapshot_into(&mut branch_edges, true);
        }
        let _ = global_edges.merge_and_score(&branch_edges);
        let _ = record_universe_extremities(&mut extremities, &universe, 0);
        state_hash = fnv_mix(state_hash, universe.state_hash());
        branches_explored += 1;
        depth_histogram[0] += 1;
        root_idx += 1;
    }

    // Phase 2: Recursive multi-depth CoW priority-queue multiverse climbing (Depth 1 -> max_tree_depth).
    let mut wave = 0u64;
    while steps_done < budget_steps {
        let expandable = frontier
            .iter()
            .enumerate()
            .filter(|(_, e)| e.tree_depth < max_tree_depth && e.visits < 4)
            .max_by(|(_, a), (_, b)| {
                let sa = frontier_score(a, &freq, &state_deduper);
                let sb = frontier_score(b, &freq, &state_deduper);
                sa.total_cmp(&sb)
                    .then_with(|| a.visits.cmp(&b.visits).reverse())
                    .then_with(|| a.tree_depth.cmp(&b.tree_depth))
            })
            .map(|(i, _)| i);

        let Some(best_idx) = expandable else {
            // Re-seed a fresh Depth-0 root if all existing frontier nodes are exhausted.
            let root_seed = fnv_mix(master_seed ^ 0x5eed_9999, wave + 1);
            let mut rng = SplitMix64::new(root_seed);
            let mut universe = Universe::new();
            let run_len = 36.min(budget_steps - steps_done);
            let profile = ALL_PROFILES[(wave as usize) % ALL_PROFILES.len()];
            let mut branch_edges = EdgeBitmap::new();
            let mut prev_loc = 0u32;
            for _ in 0..run_len {
                let sf = universe.step(&mut rng, profile);
                let hit_new = record_features(&mut freq, sf);
                let cur_loc = universe_location_id(&universe, 0, sf);
                branch_edges.record_transition(prev_loc, cur_loc);
                prev_loc = cur_loc;
                let semantic_hash = universe.semantic_state_hash();
                let state_nov = state_deduper.observe(semantic_hash);
                steps_done += 1;
                if sf != 0 || state_nov.is_new {
                    let edge_nov = global_edges.merge_and_score(&branch_edges);
                    let ext_nov = record_universe_extremities(&mut extremities, &universe, 0);
                    maybe_insert_frontier(
                        &mut frontier,
                        &universe,
                        semantic_hash,
                        state_nov,
                        &state_deduper,
                        sf,
                        hit_new || edge_nov.is_novel() || ext_nov > 0.0,
                        0,
                        max_tree_depth,
                        edge_nov.score + ext_nov,
                        BranchLineage::root(root_seed),
                        &freq,
                        &mut cow_forks,
                        &mut total_fork_dur,
                        &mut fork_samples_ns,
                    );
                }
            }
            universe.verify_all_invariants(&mut rng);
            state_hash = fnv_mix(state_hash, universe.state_hash());
            branches_explored += 1;
            depth_histogram[0] += 1;
            wave += 1;
            continue;
        };

        frontier[best_idx].visits += 1;
        let parent_precursors = frontier[best_idx].precursor_mask;
        let parent_progress = frontier[best_idx].progress;
        let parent_depth = frontier[best_idx].tree_depth;
        let parent_step_depth = frontier[best_idx].step_depth;
        let parent_lineage = frontier[best_idx].lineage.clone();
        // A child can evict this entry before its siblings are drawn.
        let parent_snap = Arc::clone(&frontier[best_idx].universe);

        let remaining_steps = budget_steps - steps_done;
        let fanout =
            FANOUT_BRANCHES.min((remaining_steps + CHILD_BURST_STEPS - 1) / CHILD_BURST_STEPS);
        let child_depth = parent_depth + 1;

        for child_idx in 0..fanout {
            if steps_done >= budget_steps {
                break;
            }
            let (mut child, c_dur, c_forks) = parent_snap.fork_snapshot();
            cow_forks += c_forks;
            total_fork_dur += c_dur;
            if c_forks > 0 {
                fork_samples_ns.push((c_dur.as_nanos() as u64) / (c_forks as u64));
            }

            let child_seed = fnv_mix(
                fnv_mix(master_seed ^ 0xc000_f00d, wave),
                child_idx as u64,
            );
            let mut rng = SplitMix64::new(child_seed);
            let mutation = FaultMutation::from_index(child_idx + (wave as usize));
            let profile = mutation_to_profile(mutation, &mut rng);
            let burst = CHILD_BURST_STEPS.min(budget_steps - steps_done);

            let mut branch_edges = EdgeBitmap::new();
            let mut prev_loc = universe_location_id(&child, mutation.tag(), 0);
            if sancov_is_compiled() {
                sancov_reset();
            }

            let mut best_child_features = 0u32;
            let mut child_hit_new = false;
            let mut last_semantic_hash = child.semantic_state_hash();
            let mut last_state_nov = StateNovelty {
                is_new: false,
                visit_count: 1,
                weight: 1.0,
                skip_frontier: false,
            };
            for _ in 0..burst {
                let sf = child.step(&mut rng, profile);
                let is_new = record_features(&mut freq, sf);
                best_child_features |= sf;
                child_hit_new |= is_new;
                let cur_loc = universe_location_id(&child, mutation.tag(), sf);
                branch_edges.record_transition(prev_loc, cur_loc);
                prev_loc = cur_loc;
                last_semantic_hash = child.semantic_state_hash();
                last_state_nov = state_deduper.observe(last_semantic_hash);
                steps_done += 1;
            }

            child.verify_all_invariants(&mut rng);
            if sancov_is_compiled() {
                sancov_snapshot_into(&mut branch_edges, true);
            }
            let edge_nov = global_edges.merge_and_score(&branch_edges);
            let ext_nov = record_universe_extremities(&mut extremities, &child, child_depth);
            state_hash = fnv_mix(state_hash, child.state_hash());
            branches_explored += 1;
            max_tree_depth_reached = max_tree_depth_reached.max(child_depth);
            depth_histogram[(child_depth as usize).min(7)] += 1;

            let child_precursors = child.precursor_mask();
            let gained_precursor = (child_precursors & !parent_precursors) != 0;
            let gained_progress = child.stage_progress() > parent_progress;
            let discovered_novelty = child_hit_new
                || (best_child_features >> RARE_COMPOUND_START) != 0
                || gained_precursor
                || gained_progress
                || edge_nov.is_novel()
                || ext_nov > 0.0
                || last_state_nov.is_new;

            if discovered_novelty && child_depth <= max_tree_depth {
                let child_lineage = parent_lineage.extend(BranchStep {
                    depth: child_depth,
                    step_offset: parent_step_depth,
                    mutation,
                    child_seed,
                });
                maybe_insert_frontier(
                    &mut frontier,
                    &child,
                    last_semantic_hash,
                    last_state_nov,
                    &state_deduper,
                    best_child_features,
                    child_hit_new || edge_nov.is_novel() || ext_nov > 0.0,
                    child_depth,
                    max_tree_depth,
                    edge_nov.score + ext_nov,
                    child_lineage,
                    &freq,
                    &mut cow_forks,
                    &mut total_fork_dur,
                    &mut fork_samples_ns,
                );
            }
        }
        wave += 1;
    }

    fork_samples_ns.sort_unstable();
    let median_fork_us = if fork_samples_ns.is_empty() {
        0.0
    } else {
        (fork_samples_ns[fork_samples_ns.len() / 2] as f64) / 1_000.0
    };

    let mut frontier_records: Vec<FrontierRecord> = frontier
        .iter()
        .map(|entry| FrontierRecord {
            suite: "vopr_tree".into(),
            depth: entry.tree_depth,
            rarity_score_milli: (frontier_score(entry, &freq, &state_deduper).max(0.0) * 1000.0)
                as u64,
            feature_mask: u64::from(entry.feature_mask),
            edge_count: global_edges.covered_edges() as u64,
            lineage: entry.lineage.clone(),
        })
        .collect();
    frontier_records.sort_by(|a, b| {
        b.rarity_score_milli
            .cmp(&a.rarity_score_milli)
            .then_with(|| b.depth.cmp(&a.depth))
    });

    if let Some(path) = frontier_file {
        let mut corpus = if path.exists() {
            FrontierCorpus::load_from_path(path).unwrap_or_else(|_| FrontierCorpus::new())
        } else {
            FrontierCorpus::new()
        };
        corpus.merge_bounded(
            FrontierCorpus {
                version: rtdb_guidance::FRONTIER_CORPUS_VERSION,
                records: frontier_records.clone(),
            },
            MAX_FRONTIER,
        );
        corpus
            .save_to_path(path)
            .expect("save vopr_tree frontier corpus");
    }

    RunStats {
        steps: steps_done,
        branches_explored,
        cow_forks,
        total_fork_dur,
        median_fork_us,
        wall_dur: host.now().duration_since(start),
        feature_freqs: freq,
        final_state_hash: state_hash,
        max_tree_depth_reached,
        depth_histogram,
        covered_edges: global_edges.covered_edges(),
        covered_buckets: global_edges.covered_buckets(),
        edge_digest: global_edges.digest(),
        unique_semantic_states: state_deduper.unique_states(),
        suppressed_duplicate_states: state_deduper.suppressed_duplicates(),
        state_deduper_digest: state_deduper.digest(),
        extremity_watermarks: extremities.max_watermarks().clone(),
    }
}

#[test]
fn cold_sancov_novelty_spike_does_not_starve_deeper_frontier_climbing() {
    let freq = [5u64; FEATURE_COUNT];
    let low_novelty = frontier_score_fields(0, 0, 4, 1, 8.0, 1.0, 0, &freq);
    let high_novelty = frontier_score_fields(0, 0, 4, 1, 80.0, 1.0, 0, &freq);
    assert!(high_novelty > low_novelty);

    let visited_cold_sancov_d1 = frontier_score_fields(0, 0, 4, 1, 20_000.0, 1.0, 1, &freq);
    let fresh_deeper_d2 = frontier_score_fields(0, 0, 4, 2, 40.0, 1.0, 0, &freq);
    assert!(
        fresh_deeper_d2 > visited_cold_sancov_d1,
        "fresh deeper frontier ({fresh_deeper_d2:.2}) must beat visited cold-sancov shallow spike ({visited_cold_sancov_d1:.2})"
    );
}

#[test]
fn antithesis_tree_replays_bit_for_bit_identically() {
    let seed = 0xA171_74E5_1500_0001u64;
    let budget = 2_000usize;
    let run_a = run_cow_tree_explorer_with_options(seed, budget, DEFAULT_MAX_TREE_DEPTH, None);
    let run_b = run_cow_tree_explorer_with_options(seed, budget, DEFAULT_MAX_TREE_DEPTH, None);

    assert_eq!(run_a.steps, budget);
    assert_eq!(run_a.steps, run_b.steps);
    assert_eq!(run_a.final_state_hash, run_b.final_state_hash);
    assert_eq!(run_a.branches_explored, run_b.branches_explored);
    assert_eq!(run_a.cow_forks, run_b.cow_forks);
    assert_eq!(run_a.feature_freqs, run_b.feature_freqs);
    assert_eq!(run_a.unique_features(), run_b.unique_features());
    assert_eq!(run_a.rare_compound_hits(), run_b.rare_compound_hits());
    assert_eq!(run_a.max_tree_depth_reached, run_b.max_tree_depth_reached);
    assert_eq!(run_a.depth_histogram, run_b.depth_histogram);
    assert_eq!(run_a.unique_semantic_states, run_b.unique_semantic_states);
    assert_eq!(
        run_a.suppressed_duplicate_states,
        run_b.suppressed_duplicate_states
    );
    assert_eq!(run_a.state_deduper_digest, run_b.state_deduper_digest);
    assert!(run_a.unique_semantic_states > 0);
    if !sancov_is_compiled() {
        assert_eq!(run_a.edge_digest, run_b.edge_digest);
    }
    eprintln!(
        "Determinism verified: seed={seed:#018x} steps={} branches={} cow_forks={} max_depth={} edges={} buckets={} unique_semantic_states={} suppressed_duplicate_states={} hash={:#018x} unique={}/{} rare_hits={}",
        run_a.steps,
        run_a.branches_explored,
        run_a.cow_forks,
        run_a.max_tree_depth_reached,
        run_a.covered_edges,
        run_a.covered_buckets,
        run_a.unique_semantic_states,
        run_a.suppressed_duplicate_states,
        run_a.final_state_hash,
        run_a.unique_features(),
        FEATURE_COUNT,
        run_a.rare_compound_hits(),
    );
}

#[test]
fn antithesis_tree_climbs_multi_depth_and_shrinks_lineage() {
    let budget = 4_000usize;
    let seed = 0xD570_4E11_CAFE_0004u64;
    let frontier_path = std::env::temp_dir().join(format!(
        "rtdb-vopr-frontier-{}-{}.json",
        std::process::id(),
        seed
    ));
    let _ = std::fs::remove_file(&frontier_path);

    let first = run_cow_tree_explorer_with_options(
        seed,
        budget,
        DEFAULT_MAX_TREE_DEPTH,
        Some(&frontier_path),
    );
    assert!(
        first.max_tree_depth_reached >= 4,
        "recursive priority-queue climber must reach depth >= 4, got {} (hist={:?})",
        first.max_tree_depth_reached,
        first.depth_histogram
    );
    assert!(
        first.covered_edges > 64,
        "expected rich EdgeBitmap coverage, got {} edges",
        first.covered_edges
    );
    assert!(
        first
            .extremity_watermarks
            .get(METRIC_MAX_BRANCH_DEPTH)
            .copied()
            .unwrap_or(0)
            >= 4
    );

    // Verify JSON frontier corpus export & warm-start import round-trip cleanly.
    let corpus = FrontierCorpus::load_from_path(&frontier_path).expect("load exported frontier");
    assert!(!corpus.records.is_empty());
    let warm = run_cow_tree_explorer_with_options(
        seed.wrapping_add(1),
        1_500,
        DEFAULT_MAX_TREE_DEPTH,
        Some(&frontier_path),
    );
    assert!(warm.branches_explored > 0);
    let _ = std::fs::remove_file(&frontier_path);

    // Verify deterministic BranchLineage shrinking on a 5-hop failing lineage.
    let deep_lineage = BranchLineage {
        root_seed: seed,
        steps: vec![
            BranchStep {
                depth: 1,
                step_offset: 10,
                mutation: FaultMutation::RandomDiverge,
                child_seed: 1001,
            },
            BranchStep {
                depth: 2,
                step_offset: 18,
                mutation: FaultMutation::DelayQuorumPastLease,
                child_seed: 1002,
            },
            BranchStep {
                depth: 3,
                step_offset: 26,
                mutation: FaultMutation::FlipBuggifySite,
                child_seed: 1003,
            },
            BranchStep {
                depth: 4,
                step_offset: 34,
                mutation: FaultMutation::PartitionDuringRepair,
                child_seed: 1004,
            },
            BranchStep {
                depth: 5,
                step_offset: 42,
                mutation: FaultMutation::BitflipUnflushedTail,
                child_seed: 1005,
            },
        ],
    };
    let shrunk = shrink_lineage(&deep_lineage, &"pin-and-erasure-race", 0, |candidate| {
        // Replay candidate lineage against a real Model Universe and trigger a synthetic
        // compound predicate when both DelayQuorumPastLease and PartitionDuringRepair appear in order.
        let mut universe = Universe::new();
        let mut root_rng = SplitMix64::new(candidate.root_seed);
        for _ in 0..8 {
            let _ = universe.step(&mut root_rng, StrategyProfile::Balanced);
        }
        let mut saw_delay = false;
        let mut saw_pair = false;
        for step in &candidate.steps {
            let mut rng = SplitMix64::new(step.child_seed);
            let profile = mutation_to_profile(step.mutation, &mut rng);
            let _ = universe.step(&mut rng, profile);
            if step.mutation == FaultMutation::DelayQuorumPastLease {
                saw_delay = true;
            }
            if saw_delay && step.mutation == FaultMutation::PartitionDuringRepair {
                saw_pair = true;
            }
        }
        Ok::<_, std::convert::Infallible>(saw_pair.then_some("pin-and-erasure-race"))
    })
    .unwrap();
    assert_eq!(shrunk.steps.len(), 2);
    assert_eq!(shrunk.steps[0].mutation, FaultMutation::DelayQuorumPastLease);
    assert_eq!(shrunk.steps[1].mutation, FaultMutation::PartitionDuringRepair);

    eprintln!(
        "vopr_tree multi-depth verified: max_depth={} hist={:?} edges={} buckets={} extremities={:?} shrunk={}",
        first.max_tree_depth_reached,
        first.depth_histogram,
        first.covered_edges,
        first.covered_buckets,
        first.extremity_watermarks,
        shrunk.format_replay(),
    );
}

#[test]
fn antithesis_tree_beats_linear_search_on_rare_states() {
    let budget: usize = std::env::var("RTDB_VOPR_STEPS")
        .or_else(|_| std::env::var("RTDB_TREE_BUDGET_STEPS"))
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let max_depth: u32 = std::env::var("RTDB_VOPR_MAX_DEPTH")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_MAX_TREE_DEPTH);
    let master_seed: u64 = std::env::var("RTDB_VOPR_MASTER_SEED")
        .ok()
        .and_then(|s| {
            let trimmed = s.trim();
            if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
                u64::from_str_radix(hex, 16).ok()
            } else {
                trimmed.parse().ok()
            }
        })
        .unwrap_or(0xD570_C000_7BEE_2026u64);
    let frontier_env_path = std::env::var(FRONTIER_ENV_VAR)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(std::path::PathBuf::from);

    let lin = run_linear_search(master_seed, budget);
    let tree = run_cow_tree_explorer_with_options(
        master_seed,
        budget,
        max_depth,
        frontier_env_path.as_deref(),
    );

    let t_lin = lin.wall_dur.as_secs_f64();
    let lin_sps = (lin.steps as f64) / t_lin.max(1e-9);
    let u_lin = lin.unique_features();
    let r_lin = lin.rare_compound_hits();

    let t_tree = tree.wall_dur.as_secs_f64();
    let br_per_s = (tree.branches_explored as f64) / t_tree.max(1e-9);
    let fork_us = tree.mean_fork_us();
    let u_tree = tree.unique_features();
    let r_tree = tree.rare_compound_hits();
    let mult = if r_lin == 0 {
        r_tree as f64
    } else {
        (r_tree as f64) / (r_lin as f64)
    };

    eprintln!(
        "Linear: {} steps in {:.3}s ({:.0} steps/s), unique_features={}/{}, rare_compound_hits={}, edges={} buckets={}, unique_semantic_states={}, suppressed_duplicate_states={}",
        lin.steps,
        t_lin,
        lin_sps,
        u_lin,
        FEATURE_COUNT,
        r_lin,
        lin.covered_edges,
        lin.covered_buckets,
        lin.unique_semantic_states,
        lin.suppressed_duplicate_states,
    );
    eprintln!(
        "CoW Tree: {} steps ({} branches, {} CoW forks, {:.2} us/fork, max_depth={}, hist={:?}) in {:.3}s ({:.1} branches/s), unique_features={}/{}, rare_compound_hits={} ({:.1}x rare hits!), edges={} buckets={}, unique_semantic_states={}, suppressed_duplicate_states={}",
        tree.steps,
        tree.branches_explored,
        tree.cow_forks,
        fork_us,
        tree.max_tree_depth_reached,
        tree.depth_histogram,
        t_tree,
        br_per_s,
        u_tree,
        FEATURE_COUNT,
        r_tree,
        mult,
        tree.covered_edges,
        tree.covered_buckets,
        tree.unique_semantic_states,
        tree.suppressed_duplicate_states,
    );
    eprintln!(
        "CoW Fork latency detail: mean={:.2} us/fork median={:.2} us/fork across {} forks (sancov={})",
        fork_us, tree.median_fork_us, tree.cow_forks, sancov_is_compiled()
    );
    eprintln!("Extremity watermarks: {:?}", tree.extremity_watermarks);
    eprintln!("Per-feature coverage breakdown (Linear vs CoW Tree):");
    for idx in 0..FEATURE_COUNT {
        let tag = if idx >= RARE_COMPOUND_START { "RARE" } else { "BASE" };
        eprintln!(
            "  [{tag} {:02}] {:<54} linear={:<6} tree={:<6}",
            idx, FEATURE_NAMES[idx], lin.feature_freqs[idx], tree.feature_freqs[idx]
        );
    }

    assert_eq!(lin.steps, budget);
    assert_eq!(tree.steps, budget);
    assert!(
        tree.max_tree_depth_reached >= 4,
        "CoW Tree must climb to depth >= 4, got {}",
        tree.max_tree_depth_reached
    );
    assert!(
        u_tree >= u_lin,
        "CoW Tree unique features ({u_tree}) should be >= Linear ({u_lin})"
    );
    assert!(
        r_tree > r_lin,
        "CoW Tree rare compound hits ({r_tree}) must strictly beat Linear ({r_lin})"
    );
    let max_fork_us = if sancov_is_compiled() { 250.0 } else { 50.0 };
    assert!(
        tree.median_fork_us < max_fork_us,
        "CoW fork_snapshot median must stay sub-{max_fork_us:.0}us/fork, got {:.2} us/fork",
        tree.median_fork_us
    );
}

#[test]
fn embedded_fork_cow_isolates_writes_and_retains_historical_reads() {
    use crate::{Database, EmbeddedConfig, EmbeddedDatabase, EmbeddedFork};
    use rtdb_client_api::Decision;

    let dir = tempfile::tempdir().unwrap();
    let id = make_db_id(1);
    let config = EmbeddedConfig::new(id, [9; 32], rtdb_effects::system::effects());
    let parent = EmbeddedDatabase::open_local(dir.path().join("db"), config, [4; 32], ScopeFilter::Database).unwrap();
    let request = |seq, ops| Submit {
        blinding: None, database_id: LogId::of(DatabaseId(id)).bytes(), retry_key: retry_key(1, seq),
        guards: Vec::new(), within: None, ops,
    };
    let put = |seq, body: &str| request(seq, vec![Mutation::Put {
        table: notes_table().clone(),
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: PLACES[0].to_vec(), suffix: vec![1] },
            units: BTreeSet::from([UNITS[0].to_vec()]),
            valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8(body.into())))]),
        },
    }]);
    let read = |fork: &EmbeddedFork, at| {
        let query = Universe::build_query(false, ValidSelect::All);
        let (cut, result) = complete(fork.read(&[query], at)).unwrap();
        let Answer::Rows { rows, .. } = result.answers.into_iter().next().unwrap().answer else { panic!() };
        assert_eq!(rows.len(), 1);
        (cut, canonicalize_row(rows.into_iter().next().unwrap().0).4)
    };
    for submit in [request(1, define_tables()), put(2, "earlier")] {
        assert!(matches!(complete(parent.submit(&submit)).unwrap(), Decision::Applied(_)));
    }
    let earlier = parent.held(crate::Standalone::cut).unwrap();
    assert!(matches!(complete(parent.submit(&put(3, "shared"))).unwrap(), Decision::Applied(_)));
    let shared = parent.held(crate::Standalone::cut).unwrap();
    let mut child = parent.fork_cow().unwrap();
    assert_eq!(child.head(), shared);
    assert!(matches!(child.submit(&put(4, "child"), Timestamp(shared.system_time.0 + 1)).unwrap(), Decision::Applied(_)));
    assert_eq!(parent.held(crate::Standalone::cut).unwrap(), shared);
    assert_eq!(read(&parent.fork_cow().unwrap(), None).1, "shared");
    assert!(matches!(complete(parent.submit(&put(4, "parent"))).unwrap(), Decision::Applied(_)));
    let current = parent.fork_cow().unwrap();
    assert_eq!(read(&current, None).1, "parent");
    assert_eq!(read(&child, None).1, "child");
    drop(parent);
    for branch in [&current, &child] {
        assert_eq!(read(branch, Some(earlier.basis.version())), (earlier, "earlier".into()));
        assert_eq!(read(branch, Some(shared.basis.version())), (shared, "shared".into()));
    }
}

#[test]
fn live_unit_masks_match_individual_probes_after_a_split_and_erasure() {
    let mut world = Universe::new();
    world.exec_put_notes(0, 0, 1, 15);
    world.exec_put_ledger(0, 0, 1, 10, Some(40), 15);
    world.exec_put_ledger(0, 0, 1, 20, Some(30), 0);
    for closed in [0, 1, 1 << 15, u16::MAX] {
        let oracle = &mut world.branches[0].oracle;
        oracle.closed_mask = closed;
        let (notes, ledger) = oracle.live_units_by_table();
        for (is_ledger, mask) in [(false, notes), (true, ledger)] {
            for unit in 0..NUM_UNITS {
                assert_eq!(mask & (1 << unit) != 0, oracle.head_truth().has_live_unit(is_ledger, unit as u8, closed));
            }
        }
    }
}
