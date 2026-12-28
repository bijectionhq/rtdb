//! Shared passive bounded traversal for multiway grouped equality joins and
//! partitioned windows.
//!
//! One explicit sans-I/O state machine ([`JoinTraversal`]) owns physical step
//! dispatch, stacked tuple levels (`<= MAX_RELATIONSHIPS`), intermediate and
//! terminal `Batch` / `Run` / `MaterializedRight` probe decisions, anchored
//! mid-run skips, `on_predicate` and staged post-join predicate evaluation,
//! pair-work telemetry, and RAII `Account` / `HoldAdmission` byte ownership.
//!
//! Callers supply authorized reads at one pinned cut via [`BatchReply`] and
//! [`RunReply`], and consume surviving terminal `(left, right)` pairs through
//! [`JoinConsumer`] ([`JoinReduction`] for grouped aggregates or
//! [`WindowConsumer`] for [`PartitionWindow`]) without materializing extended
//! tuples at the final relationship.
use crate::{
    algebra::AccessPredicate, errors::INVALID_PREDICATE, model::{ColumnType, Value}, planning::{ProbeAccess, Run},
    query::{
        equijoin::{left_alone, shows_right, JoinKey, JoinedRow, KeyEquality, MAX_JOIN_KEYS, Mode},
        join_chain::{column, MAX_RELATIONSHIPS, TupleColumn}, join_mode::{alone_on_page, reads_on},
        tuple_expr::{Kind, ScalarError, ScalarExpr}, tuple_predicate::TuplePredicate,
    },
    workspace::fields_bytes,
};
use super::{
    equijoin::{
        self, emissions, entry, eval_on_pair, Column, Fold, JoinReduction, KeyWithoutOrder, MaterializedRight, Receipt,
        Resume, SIDE_LIMIT, Side,
    },
    join_chain::Tuples, join_frontier::{after_page, holds_partners, After, Frontier}, window::PartitionWindow,
};
use crate::operators::planning::{plan_probe_access, run_workspace, JOIN_SCRATCH_BYTES, JoinMatches, ProbeInputs};
use crate::workspace::{checked_fields_bytes, with_scratch, Account, Hold, HoldAdmission};
use rtdb_budget::admission::Admission;
use rtdb_value::error::{Anomaly, Result};
use std::collections::BTreeSet;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod traversal_step;
use traversal_step as decide;

fn invalid(detail: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, detail)
}

fn probe_has_null_prefix(probe: &JoinKey, indexed_len: usize) -> bool {
    probe.values().iter().take(indexed_len).any(Value::is_null)
}

fn distinct_probes(keys: &[Option<JoinKey>], start: usize, admit: impl Fn(&JoinKey) -> bool) -> Result<Vec<JoinKey>> {
    let refs: Vec<Option<&JoinKey>> = keys
        .iter()
        .skip(start)
        .map(|slot| slot.as_ref().filter(|key| admit(key)))
        .collect();
    Ok(equijoin::probes(&refs)?.into_iter().cloned().collect())
}

impl WindowConsumer<'_> {
    /// Whether a partition or an order of the window reads a right row.
    fn orders_by_right(&self) -> bool {
        let spec = self.window.spec();
        spec.partition.iter().chain(spec.order.iter().map(|term| &term.expr)).any(reads_right)
    }
}

fn reads_right(expr: &ScalarExpr<Column>) -> bool {
    expr.columns().into_iter().any(|column| column.side == Side::Right)
}

/// Sink for surviving terminal `(left_tuple, right_row)` pairs without
/// materializing an extended `JoinedRow`.
pub trait JoinConsumer {
    /// Validate consumer preconditions against the traversal's final step mode
    /// before any tuple is processed.
    fn validate_for_traversal(&self, _last_mode: Option<Mode>) -> Result<()> {
        Ok(())
    }

    /// Consume one surviving terminal pair (`right` is `None` for no-join,
    /// unmatched `Left`, `Semi`, or `Anti`). Returns [`Fold::OverBound`] to
    /// terminate immediately on a declared output or group bound.
    fn accept(
        &mut self,
        left: &JoinedRow,
        right: Option<&JoinedRow>,
        budget: &mut impl Admission,
    ) -> Result<Fold<()>>;
}

impl JoinConsumer for JoinReduction {
    fn validate_for_traversal(&self, _last_mode: Option<Mode>) -> Result<()> {
        if self.has_predicates() {
            return Err(invalid(
                "JoinReduction driven by JoinTraversal must not duplicate on_predicate or matching",
            ));
        }
        Ok(())
    }

    fn accept(
        &mut self,
        left: &JoinedRow,
        right: Option<&JoinedRow>,
        budget: &mut impl Admission,
    ) -> Result<Fold<()>> {
        self.fold_pair(left, right, budget)
    }
}

/// Built-in terminal consumer feeding [`PartitionWindow`] directly from
/// `(left_tuple, right_row)` pairs without materializing extended tuples.
pub struct WindowConsumer<'a> {
    pub window: &'a mut PartitionWindow<Column>,
    pub dim_exprs: &'a [ScalarExpr<Column>],
}

impl JoinConsumer for WindowConsumer<'_> {
    fn validate_for_traversal(&self, last_mode: Option<Mode>) -> Result<()> {
        if self.dim_exprs.len() != self.window.spec().output_names.len() {
            return Err(invalid("Window consumer dimension expressions must match output names"));
        }
        let left_only = !last_mode.is_some_and(shows_right);
        for expr in self.dim_exprs {
            expr.check().map_err(ScalarError::into_anomaly)?;
            if left_only && reads_right(expr) {
                return Err(invalid("Semi, anti, or base-only windows reference left columns only"));
            }
        }
        if left_only && self.orders_by_right() {
            return Err(invalid("Semi, anti, or base-only windows reference left columns only"));
        }
        Ok(())
    }

    fn accept(
        &mut self,
        left: &JoinedRow,
        right: Option<&JoinedRow>,
        budget: &mut impl Admission,
    ) -> Result<Fold<()>> {
        let read = |column: &Column| column.of(left, right);
        let mut row_values = Vec::with_capacity(self.dim_exprs.len());
        for expr in self.dim_exprs {
            row_values.push(expr.eval(&read).map_err(ScalarError::into_anomaly)?);
        }
        self.window.push(row_values, 1, |expr| expr.eval(&read), budget)
    }
}

/// Table-backed right-partner capabilities needed for RTDB probe/run decisions.
/// Contains zero labels, authority tokens, codecs, or async handles.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TablePartner {
    /// True iff `indexed_len == right_key_fields.len()`.
    pub full_indexed: bool,
    /// Number of leading right key fields backed by the right index (`1..=MAX_JOIN_KEYS`).
    pub indexed_len: usize,
    /// Disclosure properties of the right table for [`plan_probe_access`].
    pub access_predicate: AccessPredicate,
    /// Whether cost-based probe-access diagnostics are permitted on this right table.
    pub allow_cost_alternatives: bool,
}

impl TablePartner {
    /// Whether a row that the index gives for `probe` may not be a partner of it.
    fn partial(&self, probe: &JoinKey) -> bool {
        !self.full_indexed || probe_has_null_prefix(probe, self.indexed_len)
    }

    fn access(&self, inputs: ProbeInputs) -> ProbeAccess {
        plan_probe_access(inputs, &self.access_predicate, self.allow_cost_alternatives).plan
    }
}

/// Where one relationship step reads its right partner rows.
#[derive(Clone, Copy, Debug)]
pub enum StepPartner<'a> {
    Table(TablePartner),
    Materialized(&'a MaterializedRight),
}

/// Declarative descriptor of one physical step in [`TraversalPlan`].
#[derive(Clone, Copy, Debug)]
pub struct TraversalStepSpec<'a> {
    /// 0-based declared relationship index (emitted relation number is `step + 1`).
    pub step: usize,
    pub mode: Mode,
    /// Left join-key expressions (`empty` iff unkeyed non-equi materialized join).
    pub left_exprs: &'a [ScalarExpr<TupleColumn>],
    pub equality: KeyEquality,
    /// Optional earlier emitted relation whose presence bit must be set before
    /// probing under [`KeyEquality::Exact`] (prevents phantom null matches after `Left`).
    pub require_present: Option<usize>,
    /// Optional relationship ON predicate over [`TupleColumn`].
    pub on_predicate: Option<&'a TuplePredicate<TupleColumn>>,
    pub partner: StepPartner<'a>,
}

/// Validated physical execution plan for one base window.
#[derive(Clone, Debug)]
pub struct TraversalPlan<'a> {
    /// Steps in validated physical execution order (`0..=MAX_RELATIONSHIPS`).
    pub steps: Vec<TraversalStepSpec<'a>>,
    /// Staged post-join predicates from `join_chain::stages_for_steps` / `stages_for_modes`.
    /// Must have exact length `steps.len() + 1`.
    pub stages: &'a [TuplePredicate<TupleColumn>],
}

/// Caller-supplied result of one authorized [`TraversalAction::ReadBatch`] read.
#[derive(Debug)]
pub struct BatchReply {
    /// Sorted matching right keys (each present in the requested `probes`, strictly `< below`).
    pub keys: Vec<Option<JoinKey>>,
    /// Lowered right rows aligned 1:1 with `keys`.
    pub rows: Vec<JoinedRow>,
    /// Exclusive upper key bound settled by this batch (`None` means every requested probe settled).
    pub below: Option<JoinKey>,
    /// RAII hold covering `keys` and `rows` against the caller's [`Account`].
    pub hold: Hold,
}

/// Caller-supplied result of one authorized [`TraversalAction::ReadRun`] page.
#[derive(Debug)]
pub struct RunReply<C> {
    /// Lowered right rows in right-index order (`len <= SIDE_LIMIT`).
    pub rows: Vec<JoinedRow>,
    /// Opaque continuation for the next page of this key's run (`None` when exhausted).
    pub next: Option<C>,
    /// RAII hold covering `rows` against the caller's [`Account`].
    pub hold: Hold,
}

/// Bounded per-step work and operator telemetry returned by [`TraversalAction::Progress`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StepProgress {
    /// Pairs enumerated or folded in this bounded step, including terminal pairs
    /// dropped by `stages[steps.len()]` (per `spec/read.allium`).
    pub pairs: usize,
    /// In-memory join window receipts produced during this step.
    pub window_receipts: Vec<Receipt>,
    pub run_reads: usize,
    pub run_pairs: usize,
    pub run_replayed: usize,
    pub right_slots: usize,
}

/// One explicit bounded action requested or reported by [`JoinTraversal`].
#[derive(Debug)]
pub enum TraversalAction<C> {
    /// Request one authorized batched probe read for declared relationship `step`.
    /// `probes` is strictly ascending, deduplicated, non-empty, and `<= SIDE_LIMIT`.
    ReadBatch {
        step: usize,
        probes: Vec<JoinKey>,
        existence: bool,
        max_rows: usize,
    },
    /// Request one authorized single-key run page for declared relationship `step`.
    ReadRun {
        step: usize,
        probe: JoinKey,
        want: usize,
        adaptive: bool,
        continuation: Option<C>,
    },
    /// One bounded unit of work completed; caller charges work budgets, records
    /// telemetry, checks cancellation, and calls [`JoinTraversal::advance`].
    Progress(StepProgress),
    /// The terminal consumer returned [`Fold::OverBound`]; every stacked level
    /// has already been released.
    OverBound,
    /// The entire base window completed and every stacked level has been released.
    Done,
}

/// The ON of a step, and whether it can fail for a pair.
struct On {
    pred: TuplePredicate<Column>,
    can_fail: bool,
}

struct StepCompiled<'a> {
    step: usize,
    mode: Mode,
    left_exprs: &'a [ScalarExpr<TupleColumn>],
    equality: KeyEquality,
    require_present: Option<usize>,
    on_predicate: Option<On>,
    partner: StepPartner<'a>,
}

impl StepCompiled<'_> {
    /// Whether an ON decides which partners match.
    fn filtered(&self) -> bool { self.on_predicate.is_some() }

    fn can_fail(&self) -> bool { self.on_predicate.as_ref().is_some_and(|on| on.can_fail) }

    fn matches(&self, left: &JoinedRow, right: &JoinedRow) -> Result<bool> {
        self.on_predicate.as_ref().map_or(Ok(true), |on| eval_on_pair(&on.pred, left, right))
    }

    /// Whether the join reads only if there is a partner.
    fn existence(&self) -> bool { decide::existence_only(shows_right(self.mode), self.filtered()) }

    /// Whether `found` partners settle a left row before its run ends. Under an ON its matches tell that.
    fn decides(&self, found: usize) -> bool {
        !self.filtered() && decide::found_decides(shows_right(self.mode), found)
    }

    fn ask_batch<C>(&self, probes: Vec<JoinKey>, awaits: Awaiting<C>) -> Turn<C> {
        Turn::read(awaits, TraversalAction::ReadBatch {
            step: self.step,
            probes,
            existence: self.existence(),
            max_rows: SIDE_LIMIT,
        })
    }
}

/// What every level of a traversal reads: the steps of its plan, the predicates behind them, and the account.
struct Shape<'a> {
    steps: Vec<StepCompiled<'a>>,
    stages: &'a [TuplePredicate<TupleColumn>],
    final_stage: Option<TuplePredicate<Column>>,
    account: Account,
}

impl Shape<'_> {
    fn sink<'s, J, B>(&'s self, consumer: &'s mut J, budget: &'s mut B) -> Sink<'s, J, B> {
        Sink { stage: self.final_stage.as_ref(), consumer, budget }
    }
}

/// Where a level stands: its step, its left rows, and the join key of each.
#[derive(Clone, Copy)]
struct Place<'s, 'a> {
    shape: &'s Shape<'a>,
    step: &'s StepCompiled<'a>,
    depth: usize,
    tuples: &'s Tuples,
    keys: &'s [Option<JoinKey>],
}

impl<'s> Place<'s, '_> {
    fn rows(&self) -> &'s [JoinedRow] { self.tuples.rows() }

    fn slots(&self) -> usize { self.rows().len() }

    /// The tuples that pass the predicate behind this step, for the level behind it, where any is left.
    fn child(&self, tuples: Tuples, mut admission: HoldAdmission) -> Result<Option<Child>> {
        let depth = self.depth + 1;
        let tuples = tuples.retain_checked(entry(self.shape.stages, depth)?, &mut admission)?;
        Ok((!tuples.rows().is_empty()).then_some(Child { depth, tuples, admission }))
    }

    /// The materialized partners of a left row, before any ON.
    fn partners<'m>(&self, partner: &'m MaterializedRight, ordinal: usize) -> Result<&'m [JoinedRow]> {
        if partner.is_unkeyed() {
            return Ok(partner.rows());
        }
        Ok(match entry(self.keys, ordinal)? {
            Some(key) => partner.run_for(key),
            None => &[],
        })
    }

    /// The first left row from `from` on whose partners the window does not hold.
    fn settled_end(&self, window: &BatchWindow, from: usize) -> usize {
        self.keys
            .iter()
            .enumerate()
            .skip(from)
            .find(|(_, key)| key.as_ref().is_some_and(|key| !window.settles(key)))
            .map_or(self.slots(), |(slot, _)| slot)
    }

    /// How many distinct keys are still to read.
    fn unsettled(&self, pending: &Frontier<JoinKey>) -> usize {
        self.keys.iter().flatten().filter(|key| pending.admits(Some(*key))).collect::<BTreeSet<_>>().len()
    }
}

/// The level to open next, with what holds its tuples.
struct Child {
    depth: usize,
    tuples: Tuples,
    admission: HoldAdmission,
}

/// What a level does in one turn.
struct Turn<C> {
    /// What the caller is told or asked for. Without one the traversal goes on.
    action: Option<TraversalAction<C>>,
    /// Whether the level has no left row left.
    finished: bool,
    child: Option<Child>,
    awaits: Awaiting<C>,
}

impl<C> Turn<C> {
    fn quiet() -> Self { Self { action: None, finished: false, child: None, awaits: Awaiting::None } }

    fn finished() -> Self { Self { finished: true, ..Self::quiet() } }

    fn act(action: TraversalAction<C>) -> Self { Self { action: Some(action), ..Self::quiet() } }

    fn read(awaits: Awaiting<C>, action: TraversalAction<C>) -> Self { Self { awaits, ..Self::act(action) } }

    /// Reports `progress` where the turn did something that the caller records.
    fn tell(progress: StepProgress) -> Self {
        let told = decide::is_told(
            progress.pairs, progress.run_reads, progress.right_slots, progress.run_replayed, progress.window_receipts.len(),
        );
        Self { action: told.then_some(TraversalAction::Progress(progress)), ..Self::quiet() }
    }
}

struct BatchWindow {
    from: Option<JoinKey>,
    keys: Vec<Option<JoinKey>>,
    rows: Vec<JoinedRow>,
    below: Option<JoinKey>,
    _hold: Hold,
}

impl BatchWindow {
    fn settles(&self, key: &JoinKey) -> bool {
        holds_partners(self.from.as_ref(), self.below.as_ref(), key)
    }
}

struct IntermediateTableState<C> {
    ordinal: usize,
    emitted: usize,
    run: Option<C>,
    run_skip: usize,
    matched_any: bool,

    // Ephemeral slice state; dropped before pushing any child level.
    slice_started: bool,
    plan: ProbeInputs,
    frontier: Frontier<JoinKey>,
    windows: [Option<BatchWindow>; 2],
    pairs: Vec<(usize, Option<JoinedRow>)>,
    pair_holds: Hold,
    progress: StepProgress,
}

impl<C: Clone> IntermediateTableState<C> {
    fn new(account: &Account) -> Self {
        Self {
            ordinal: 0,
            emitted: 0,
            run: None,
            run_skip: 0,
            matched_any: false,
            slice_started: false,
            plan: ProbeInputs::fresh(0, SIDE_LIMIT),
            frontier: Frontier::All,
            windows: [None, None],
            pairs: Vec::new(),
            pair_holds: account.empty_hold(),
            progress: StepProgress::default(),
        }
    }

    /// Goes to the next left row.
    fn next_row(&mut self) {
        self.ordinal += 1;
        self.emitted = 0;
        self.run = None;
        self.run_skip = 0;
        self.matched_any = false;
    }

    /// Takes the place that [`after_page`] gave. `page` is where the page that was read starts.
    fn go_on(&mut self, after: After, page: Option<C>, next: Option<C>) {
        match after {
            After::Settled { alone } => {
                if alone {
                    self.pairs.push((self.ordinal, None));
                    self.progress.run_pairs += 1;
                }
                self.plan.ran();
                self.next_row();
            },
            After::Next => {
                self.run = next;
                self.run_skip = 0;
            },
            After::Again { skip } => {
                self.run = page;
                self.run_skip = skip;
            },
        }
    }

    fn turn(&mut self, place: Place<'_, '_>, table: &TablePartner) -> Result<Turn<C>> {
        while !decide::slice_ends(self.pairs.len(), SIDE_LIMIT, self.ordinal, place.slots()) {
            if let Some(turn) = self.pair_row(place, table)? {
                return Ok(turn);
            }
        }
        self.close_slice(place)
    }

    /// Pairs the next left row with the partners at hand, or asks for the read that gives them.
    fn pair_row(&mut self, place: Place<'_, '_>, table: &TablePartner) -> Result<Option<Turn<C>>> {
        if decide::run_begun(self.run.is_some(), self.run_skip) {
            let probe = entry(place.keys, self.ordinal)?
                .as_ref()
                .ok_or_else(|| invalid("Intermediate run resume missing join key"))?;
            return Ok(Some(self.ask_run(place.step, table, probe)));
        }
        if let Some(probes) = self.first_probes(place)? {
            return Ok(Some(place.step.ask_batch(probes.clone(), Awaiting::IntermediateBatch { slot: 0, probes })));
        }
        let Some(key) = entry(place.keys, self.ordinal)?.as_ref() else {
            self.pair_unkeyed(place.step.mode);
            return Ok(None);
        };
        if let Some(probes) = self.open_probes(place, table, key)? {
            return Ok(Some(place.step.ask_batch(probes.clone(), Awaiting::IntermediateBatch { slot: 1, probes })));
        }
        let Some(slot) = self.window_of(key) else {
            return Ok(Some(self.ask_run(place.step, table, key)));
        };
        self.pair_window(place, slot)?;
        Ok(None)
    }

    /// Asks for the next page of the run of one key.
    fn ask_run(&mut self, step: &StepCompiled<'_>, table: &TablePartner, probe: &JoinKey) -> Turn<C> {
        self.slice_started = true;
        let (want, adaptive) = decide::run_want(
            self.run_skip, step.filtered(), shows_right(step.mode), table.partial(probe), self.pairs.len(), SIDE_LIMIT,
        );
        Turn::read(Awaiting::IntermediateRun { page_anchor: self.run.clone() }, TraversalAction::ReadRun {
            step: step.step,
            probe: probe.clone(),
            want,
            adaptive,
            continuation: self.run.take(),
        })
    }

    /// The keys that a fresh slice asks for first: those of all left rows still to pair.
    fn first_probes(&mut self, place: Place<'_, '_>) -> Result<Option<Vec<JoinKey>>> {
        if self.slice_started {
            return Ok(None);
        }
        self.slice_started = true;
        let probes = distinct_probes(place.keys, self.ordinal, |_| true)?;
        if probes.is_empty() {
            self.frontier = Frontier::Done;
            return Ok(None);
        }
        Ok(Some(probes))
    }

    /// The keys behind the first batch, where `key` is one of them and another batch costs less than its run.
    fn open_probes(&mut self, place: Place<'_, '_>, table: &TablePartner, key: &JoinKey) -> Result<Option<Vec<JoinKey>>> {
        if self.emitted != 0 || !self.frontier.admits(Some(key)) || self.window_of(key).is_some() {
            return Ok(None);
        }
        let probes = distinct_probes(place.keys, self.ordinal, |key| self.frontier.admits(Some(key)))?;
        self.plan.unsettled = probes.len();
        self.plan.room = SIDE_LIMIT - self.pairs.len();
        if table.access(self.plan) != ProbeAccess::Batch || probes.is_empty() {
            return Ok(None);
        }
        self.windows[1] = None;
        Ok(Some(probes))
    }

    /// The batch window that holds the partners of `key`.
    fn window_of(&self, key: &JoinKey) -> Option<usize> {
        self.windows.iter().position(|window| window.as_ref().is_some_and(|window| window.settles(key)))
    }

    /// A left row without a key has no partner.
    fn pair_unkeyed(&mut self, mode: Mode) {
        if emissions(mode, 0) == 1 {
            self.pairs.push((self.ordinal, None));
            self.progress.run_pairs += 1;
        }
        self.next_row();
    }

    /// Pairs the left rows whose partners the window in `slot` holds.
    fn pair_window(&mut self, place: Place<'_, '_>, slot: usize) -> Result<()> {
        let missing = || invalid("Missing join window");
        let window = self.windows.get_mut(slot).and_then(Option::take).ok_or_else(missing)?;
        let end = place.settled_end(&window, self.ordinal);
        let keys = place.keys.get(..end).ok_or_else(missing)?;
        let receipt = if place.step.filtered() {
            self.match_window(place, &window, keys)?
        } else {
            self.page_window(place, &window, keys)?
        };
        self.progress.window_receipts.push(receipt);
        *self.windows.get_mut(slot).ok_or_else(missing)? = Some(window);
        Ok(())
    }

    /// Pairs the left rows of `keys` with the partners in `window` that pass the ON, until the slice is full.
    fn match_window(&mut self, place: Place<'_, '_>, window: &BatchWindow, keys: &[Option<JoinKey>]) -> Result<Receipt> {
        let mut scratch = place.shape.account.scoped_admission();
        with_scratch(&mut scratch, run_workspace(window.keys.len()), |_| {
            let index = JoinMatches::new(keys, &window.keys, JOIN_SCRATCH_BYTES);
            let mut enumerated = 0usize;
            while !decide::slice_ends(self.pairs.len(), SIDE_LIMIT, self.ordinal, keys.len()) {
                self.match_row(place, window, &index.run(self.ordinal), &mut enumerated)?;
            }
            Ok(Receipt {
                strategy: index.strategy(),
                workspace_bytes: index.workspace_bytes(),
                enumerated,
                replayed: 0,
            })
        })
    }

    /// Pairs one left row under the ON, and stands behind it, or within its run where the slice is full before the run ends.
    fn match_row(&mut self, place: Place<'_, '_>, window: &BatchWindow, run: &Run<'_>, enumerated: &mut usize) -> Result<()> {
        let before = self.pairs.len();
        let (matched, cut) = self.match_run(place, window, run, enumerated)?;
        if let Some(looked) = cut {
            self.emitted = self.pairs.len() - before;
            self.run = None;
            self.run_skip = looked;
            self.matched_any = true;
            return Ok(());
        }
        if decide::ends_alone(matched, left_alone(place.step.mode, false)) {
            *enumerated += 1;
            self.pairs.push((self.ordinal, None));
        }
        self.next_row();
        Ok(())
    }

    /// Whether a partner in the window matched the left row, and how many were looked at where the full slice cuts the run.
    fn match_run(
        &mut self, place: Place<'_, '_>, window: &BatchWindow, run: &Run<'_>, enumerated: &mut usize,
    ) -> Result<(bool, Option<usize>)> {
        let mode = place.step.mode;
        let left = entry(place.rows(), self.ordinal)?;
        let mut matched = false;
        for nth in 0..run.len() {
            let Some(slot) = run.get(nth) else { break };
            *enumerated += 1;
            let row = entry(&window.rows, slot)?;
            if place.step.matches(left, row)? {
                self.pair_copied(place, row, !std::mem::replace(&mut matched, true))?;
                let full = decide::slice_full(shows_right(mode), self.pairs.len(), SIDE_LIMIT);
                if full {
                    return Ok((true, decide::cuts_run(full, nth + 1, run.len()).then_some(nth + 1)));
                }
            }
            if !reads_on(mode, matched, place.step.can_fail()) { break; }
        }
        Ok((matched, None))
    }

    /// Gives what a match in a batch window gives, with a charged copy of the partner where the join shows it.
    fn pair_copied(&mut self, place: Place<'_, '_>, row: &JoinedRow, first: bool) -> Result<()> {
        match place.step.mode {
            Mode::Inner | Mode::Left => {
                self.pair_holds.absorb(place.shape.account.hold(checked_fields_bytes(row)?)?);
                self.pairs.push((self.ordinal, Some(row.clone())));
            },
            Mode::Semi if first => self.pairs.push((self.ordinal, None)),
            Mode::Semi | Mode::Anti => {},
        }
        Ok(())
    }

    /// Pairs the left rows of `keys` with their partners in `window`, where no ON decides.
    fn page_window(&mut self, place: Place<'_, '_>, window: &BatchWindow, keys: &[Option<JoinKey>]) -> Result<Receipt> {
        let from = Resume { left: self.ordinal, emitted: self.emitted };
        let room = SIDE_LIMIT - self.pairs.len();
        let page = equijoin::page(place.step.mode, keys, &window.keys, from, room, JOIN_SCRATCH_BYTES)?;
        for pair in page.pairs {
            let right = pair.right.map(|slot| entry(&window.rows, slot)).transpose()?;
            if let Some(row) = right {
                self.pair_holds.absorb(place.shape.account.hold(checked_fields_bytes(row)?)?);
            }
            self.pairs.push((pair.left, right.cloned()));
        }
        let Resume { left, emitted } = page.resume.unwrap_or(Resume { left: keys.len(), emitted: 0 });
        self.ordinal = left;
        self.emitted = emitted;
        self.run = None;
        self.run_skip = emitted;
        self.matched_any = emitted > 0;
        Ok(page.receipt)
    }

    /// Gives the pairs of the slice to the next level. The batch windows are released before they are copied there.
    fn close_slice(&mut self, place: Place<'_, '_>) -> Result<Turn<C>> {
        self.windows = [None, None];
        self.slice_started = false;
        self.frontier = Frontier::All;
        self.plan = ProbeInputs::fresh(0, SIDE_LIMIT);
        let pairs = std::mem::take(&mut self.pairs);
        let pair_holds = self.pair_holds.take();
        let mut progress = std::mem::take(&mut self.progress);
        progress.pairs = pairs.len();
        let finished = self.ordinal >= place.slots();
        if pairs.is_empty() {
            return Ok(Turn { finished, ..Turn::tell(progress) });
        }
        let mut admission = place.shape.account.scoped_admission();
        let tuples = place.tuples.extend(place.step.step + 1, pairs, &mut admission)?;
        drop(pair_holds);
        let child = place.child(tuples, admission)?;
        Ok(Turn { finished, child, ..Turn::act(TraversalAction::Progress(progress)) })
    }

    /// Takes the reply to the batch that `slot` asked for.
    fn take_batch(&mut self, slot: usize, probes: &[JoinKey], reply: BatchReply) -> Result<()> {
        validate_batch_keys(probes, &reply.keys, reply.below.as_ref())?;
        let least = probes.first().ok_or_else(|| invalid("Batch reply supplied for empty probes"))?.clone();
        let (settled_any, frontier) = Frontier::opened(least.clone(), reply.below.clone());
        let window = self.windows.get_mut(slot).ok_or_else(|| invalid("Missing join window"))?;
        self.progress.right_slots += reply.rows.len();
        self.plan.batched(settled_any);
        self.frontier = frontier;
        *window = Some(BatchWindow {
            from: Some(least),
            keys: reply.keys,
            rows: reply.rows,
            below: reply.below,
            _hold: reply.hold,
        });
        Ok(())
    }

    /// Takes a page of the run of the left row. `page_anchor` is where the page starts.
    fn take_page(&mut self, place: Place<'_, '_>, page_anchor: Option<C>, reply: RunReply<C>) -> Result<()> {
        let RunReply { rows: found, next, hold } = reply;
        let (skip, len) = (self.run_skip, found.len());
        self.progress.run_reads += 1;
        if decide::page_used(skip, len) {
            drop(found);
            drop(hold);
            return self.skip_page(place.step.mode, len, next);
        }
        self.progress.run_replayed += skip;
        self.run_skip = 0;
        let (looked, decided) = self.match_page(place, found, skip, hold)?;
        let after = after_page(place.step.mode, self.matched_any, decided, looked, len, next.is_some());
        self.go_on(after, page_anchor, next);
        Ok(())
    }

    /// Passes over a page of `len` rows that were all used before.
    fn skip_page(&mut self, mode: Mode, len: usize, next: Option<C>) -> Result<()> {
        let rest = self.run_skip - len;
        self.progress.run_replayed += len;
        if decide::stale_skip(next.is_some(), rest) {
            return Err(invalid("Stale join run skip past end of run"));
        }
        let after = after_page(mode, self.matched_any, false, len, len, next.is_some());
        self.go_on(after, None, next);
        self.run_skip = rest;
        Ok(())
    }

    /// Pairs the left row with the partners of a page behind its first `skip` rows. Gives how many rows of the page are used,
    /// and whether they decide the left row.
    fn match_page(&mut self, place: Place<'_, '_>, found: Vec<JoinedRow>, skip: usize, mut hold: Hold) -> Result<(usize, bool)> {
        let step = place.step;
        let left = entry(place.rows(), self.ordinal)?;
        let len = found.len();
        for (at, row) in found.into_iter().enumerate().skip(skip) {
            if !step.matches(left, &row)? {
                continue;
            }
            self.pair_found(step.mode, row, &mut hold);
            if decide::slice_full(shows_right(step.mode), self.pairs.len(), SIDE_LIMIT) {
                return Ok((at + 1, false));
            }
            if !reads_on(step.mode, true, step.can_fail()) {
                return Ok((len, true));
            }
        }
        Ok((len, false))
    }

    /// Gives what a match in a page gives. The partner that the join shows keeps its share of the hold of the page.
    fn pair_found(&mut self, mode: Mode, row: JoinedRow, hold: &mut Hold) {
        let first = !std::mem::replace(&mut self.matched_any, true);
        match mode {
            Mode::Inner | Mode::Left => {
                let bytes = (fields_bytes(&row) as u64).min(hold.bytes());
                self.pair_holds.absorb(hold.split(bytes));
                self.pairs.push((self.ordinal, Some(row)));
                self.emitted += 1;
                self.progress.run_pairs += 1;
            },
            Mode::Semi if first => {
                self.pairs.push((self.ordinal, None));
                self.progress.run_pairs += 1;
            },
            Mode::Semi | Mode::Anti => {},
        }
    }
}

struct ActiveTerminalRun<C> {
    probe: JoinKey,
    hot_slots: Vec<usize>,
    before: usize,
    matched: Vec<bool>,
    continuation: Option<C>,
}

impl<C> ActiveTerminalRun<C> {
    /// The run of `probe`, before its first page, for every left row with that key.
    fn of(probe: JoinKey, place: Place<'_, '_>) -> Self {
        let hot_slots: Vec<usize> = place
            .keys
            .iter()
            .enumerate()
            .filter(|(_, key)| key.as_ref() == Some(&probe))
            .map(|(slot, _)| slot)
            .collect();
        let matched = vec![false; hot_slots.len()];
        Self { probe, hot_slots, before: 0, matched, continuation: None }
    }

    /// Asks for the next page of the run.
    fn ask(&mut self, step: &StepCompiled<'_>, table: &TablePartner) -> Turn<C> {
        let want = decide::terminal_want(step.existence(), table.partial(&self.probe), SIDE_LIMIT);
        Turn::read(Awaiting::TerminalRun, TraversalAction::ReadRun {
            step: step.step,
            probe: self.probe.clone(),
            want,
            adaptive: want > 1,
            continuation: self.continuation.take(),
        })
    }

    /// Folds a page of the run, and says whether the run ends behind it. `last` says that it has no other page.
    fn fold<J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, partners: &[JoinedRow], last: bool, sink: &mut Sink<'_, J, B>,
    ) -> Result<(Fold<usize>, bool)> {
        let left: Vec<&JoinedRow> =
            self.hot_slots.iter().map(|&slot| entry(place.rows(), slot)).collect::<Result<_>>()?;
        let ended = last || place.step.decides(partners.len());
        let fold = sink.fold_page(place.step, &left, partners, self.before, &mut self.matched, ended)?;
        self.before += partners.len();
        Ok((fold, ended || self.decided(place.step)))
    }

    /// Whether the matches under the ON settle every left row of the run.
    fn decided(&self, step: &StepCompiled<'_>) -> bool {
        step.filtered() && self.matched.iter().all(|&matched| !reads_on(step.mode, matched, step.can_fail()))
    }
}

struct TerminalTableState<C> {
    pending: Frontier<JoinKey>,
    access: ProbeAccess,
    inputs: ProbeInputs,
    active_run: Option<ActiveTerminalRun<C>>,
}

impl<C> TerminalTableState<C> {
    fn new() -> Self {
        Self {
            pending: Frontier::All,
            access: ProbeAccess::Batch,
            inputs: ProbeInputs::fresh(0, usize::MAX),
            active_run: None,
        }
    }

    fn turn<J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, table: &TablePartner, sink: &mut Sink<'_, J, B>,
    ) -> Result<Turn<C>> {
        if let Some(active) = self.active_run.as_mut() {
            return Ok(active.ask(place.step, table));
        }
        let first = place.keys.iter().flatten().filter(|key| self.pending.admits(Some(*key))).min().cloned();
        if !matches!(self.pending, Frontier::All) && first.is_none() {
            return Ok(Turn::finished());
        }
        match self.access {
            ProbeAccess::Batch => self.open_batch(place, sink),
            ProbeAccess::Run => {
                let probe = first.ok_or_else(|| invalid("Terminal run missing probe key"))?;
                Ok(self.active_run.insert(ActiveTerminalRun::of(probe, place)).ask(place.step, table))
            },
        }
    }

    /// Asks for the partners of every key still to read. Where no left row has a key, they are folded without a read.
    fn open_batch<J: JoinConsumer, B: Admission>(
        &self, place: Place<'_, '_>, sink: &mut Sink<'_, J, B>,
    ) -> Result<Turn<C>> {
        let probes = distinct_probes(place.keys, 0, |key| self.pending.admits(Some(key)))?;
        if !probes.is_empty() {
            return Ok(place.step.ask_batch(probes.clone(), Awaiting::TerminalBatch { probes }));
        }
        let keys: Vec<Option<&JoinKey>> = place.keys.iter().map(Option::as_ref).collect();
        let rows: Vec<&JoinedRow> = place.rows().iter().collect();
        let Fold::Folded(receipt) = sink.fold_window(place.step, (&keys, &rows), (&[], &[]))? else {
            return Ok(Turn::act(TraversalAction::OverBound));
        };
        Ok(Turn {
            finished: true,
            ..Turn::act(TraversalAction::Progress(StepProgress {
                pairs: receipt.enumerated,
                window_receipts: vec![receipt],
                ..StepProgress::default()
            }))
        })
    }

    /// Folds the left rows that a batch reply settles, and plans the read behind it.
    fn fold_batch<J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, table: &TablePartner, probes: &[JoinKey], reply: BatchReply, sink: &mut Sink<'_, J, B>,
    ) -> Result<Turn<C>> {
        validate_batch_keys(probes, &reply.keys, reply.below.as_ref())?;
        let first = probes.first().ok_or_else(|| invalid("Batch reply supplied for empty probes"))?;
        let settled = self.settled(place, reply.below.as_ref());
        let settled_any = settled.iter().any(|(key, _)| key.is_some());
        if let Some(below) = &reply.below
            && !decide::goes_on(settled_any, first < below, first == below)
        {
            return Err(invalid("Batch reply below bound failed forward progress"));
        }
        let fold = sink.fold_settled(place.step, &settled, &reply)?;
        drop(reply.hold);
        let Fold::Folded(progress) = fold else {
            return Ok(Turn::act(TraversalAction::OverBound));
        };
        let finished = reply.below.is_none();
        if let Some(below) = reply.below {
            self.inputs.batched(settled_any);
            self.pending = self.pending.behind(Some(below));
            self.replan(place, table);
        }
        Ok(Turn { finished, ..Turn::tell(progress) })
    }

    /// The left rows that a reply with this bound settles.
    fn settled<'s>(&self, place: Place<'s, '_>, below: Option<&JoinKey>) -> Vec<(Option<&'s JoinKey>, &'s JoinedRow)> {
        place.keys.iter().map(Option::as_ref).zip(place.rows()).filter(|&(key, _)| self.pending.settles(below, key)).collect()
    }

    fn replan(&mut self, place: Place<'_, '_>, table: &TablePartner) {
        self.inputs.unsettled = place.unsettled(&self.pending);
        self.access = table.access(self.inputs);
    }

    fn fold_run<J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, table: &TablePartner, reply: RunReply<C>, sink: &mut Sink<'_, J, B>,
    ) -> Result<Turn<C>> {
        let RunReply { rows, next, hold } = reply;
        let active = self.active_run.as_mut().ok_or_else(|| invalid("Missing active terminal run"))?;
        let (fold, ended) = active.fold(place, &rows, next.is_none(), sink)?;
        drop(hold);
        let Fold::Folded(pairs) = fold else {
            return Ok(Turn::act(TraversalAction::OverBound));
        };
        active.continuation = next;
        let finished = ended && self.close_run(place, table)?;
        Ok(Turn {
            finished,
            ..Turn::act(TraversalAction::Progress(StepProgress {
                pairs,
                run_reads: 1,
                run_pairs: pairs,
                ..StepProgress::default()
            }))
        })
    }

    /// Settles the key of the run, and says whether it was the last one.
    fn close_run(&mut self, place: Place<'_, '_>, table: &TablePartner) -> Result<bool> {
        let active = self.active_run.take().ok_or_else(|| invalid("Missing active terminal run"))?;
        self.inputs.ran();
        self.pending = Frontier::After(active.probe);
        self.replan(place, table);
        Ok(self.inputs.unsettled == 0)
    }
}

/// Where the fold of a last step over materialized partners stands.
#[derive(Default)]
struct TerminalMaterializedState {
    next_ordinal: usize,
    run_offset: usize,
    matched: bool,
    reported_right_slots: bool,
}

impl TerminalMaterializedState {
    fn turn<C, J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, partner: &MaterializedRight, sink: &mut Sink<'_, J, B>,
    ) -> Result<Turn<C>> {
        let slots = place.slots();
        if self.next_ordinal >= slots {
            return Ok(Turn::finished());
        }
        let mut pairs = 0usize;
        while !decide::slice_ends(pairs, SIDE_LIMIT, self.next_ordinal, slots) {
            let Fold::Folded(folded) = self.fold_chunk(place, partner, sink)? else {
                return Ok(Turn::act(TraversalAction::OverBound));
            };
            pairs += folded;
        }
        let told = std::mem::replace(&mut self.reported_right_slots, true);
        Ok(Turn {
            finished: self.next_ordinal >= slots,
            ..Turn::act(TraversalAction::Progress(StepProgress {
                pairs,
                run_pairs: pairs,
                right_slots: if told { 0 } else { partner.len() },
                ..StepProgress::default()
            }))
        })
    }

    /// Folds the next partners of the left row, and goes to the next row where they are the last or decide it.
    fn fold_chunk<J: JoinConsumer, B: Admission>(
        &mut self, place: Place<'_, '_>, partner: &MaterializedRight, sink: &mut Sink<'_, J, B>,
    ) -> Result<Fold<usize>> {
        let step = place.step;
        let left = entry(place.rows(), self.next_ordinal)?;
        let run = place.partners(partner, self.next_ordinal)?;
        let end = decide::chunk_end(self.run_offset, run.len(), SIDE_LIMIT);
        let chunk = run.get(self.run_offset..end).ok_or_else(|| invalid("Stale join position"))?;
        let ended = end == run.len();
        let decided = step.decides(chunk.len());
        let marks = std::slice::from_mut(&mut self.matched);
        let fold = sink.fold_page(step, &[left], chunk, self.run_offset, marks, ended || decided)?;
        self.matched |= decided;
        self.run_offset = end;
        if ended || !reads_on(step.mode, self.matched, step.can_fail()) {
            self.next_ordinal += 1;
            self.run_offset = 0;
            self.matched = false;
        }
        Ok(fold)
    }
}

/// Pairs the left rows from `resume` on with their materialized partners, for the next level.
fn pair_materialized<C>(place: Place<'_, '_>, partner: &MaterializedRight, resume: &mut Resume) -> Result<Turn<C>> {
    if resume.left >= place.slots() {
        return Ok(Turn::finished());
    }
    let page = page_materialized(place, partner, *resume)?;
    let finished = page.resume.is_none();
    *resume = page.resume.unwrap_or(Resume { left: place.slots(), emitted: 0 });
    let pairs: Vec<(usize, Option<&JoinedRow>)> = page
        .pairs
        .iter()
        .map(|pair| Ok((pair.left, pair.right.map(|slot| entry(partner.rows(), slot)).transpose()?)))
        .collect::<Result<_>>()?;
    let mut admission = place.shape.account.scoped_admission();
    let tuples = place.tuples.extend_refs(place.step.step + 1, &pairs, &mut admission)?;
    let child = place.child(tuples, admission)?;
    Ok(Turn {
        finished,
        child,
        ..Turn::act(TraversalAction::Progress(StepProgress {
            pairs: pairs.len(),
            window_receipts: vec![page.receipt],
            ..StepProgress::default()
        }))
    })
}

fn page_materialized(place: Place<'_, '_>, partner: &MaterializedRight, from: Resume) -> Result<equijoin::Page> {
    let step = place.step;
    if partner.is_unkeyed() || step.filtered() {
        let on = step.on_predicate.as_ref().map(|on| &on.pred);
        return partner.page_pairs_filtered(step.mode, place.keys, place.rows(), on, from, SIDE_LIMIT);
    }
    partner.page_pairs(step.mode, place.keys, from, SIDE_LIMIT)
}

enum LevelState<C> {
    IntermediateMaterialized {
        resume: Resume,
    },
    IntermediateTable(IntermediateTableState<C>),
    TerminalMaterialized(TerminalMaterializedState),
    TerminalTable(TerminalTableState<C>),
}

struct Level<C> {
    depth: usize,
    tuples: Tuples,
    keys: Vec<Option<JoinKey>>,
    _admission: HoldAdmission,
    state: LevelState<C>,
}

impl<C: Clone> Level<C> {
    fn open(
        depth: usize,
        mut tuples: Tuples,
        mut admission: HoldAdmission,
        shape: &Shape<'_>,
    ) -> Result<Self> {
        let step = entry(&shape.steps, depth)?;
        let is_terminal = depth + 1 == shape.steps.len();
        let keys = if step.left_exprs.is_empty() {
            Vec::new()
        } else {
            tuples.keys_by(step.left_exprs, step.equality, step.require_present, &mut admission)?
        };
        let state = match (is_terminal, step.partner) {
            (false, StepPartner::Materialized(_)) => {
                LevelState::IntermediateMaterialized { resume: Resume::default() }
            },
            (false, StepPartner::Table(_)) => {
                LevelState::IntermediateTable(IntermediateTableState::new(&shape.account))
            },
            (true, StepPartner::Materialized(_)) => {
                LevelState::TerminalMaterialized(TerminalMaterializedState::default())
            },
            (true, StepPartner::Table(_)) => LevelState::TerminalTable(TerminalTableState::new()),
        };
        Ok(Self { depth, tuples, keys, _admission: admission, state })
    }

    fn parts<'s, 'a>(&'s mut self, shape: &'s Shape<'a>) -> Result<(Place<'s, 'a>, &'s mut LevelState<C>)> {
        let step = entry(&shape.steps, self.depth)?;
        let place = Place { shape, step, depth: self.depth, tuples: &self.tuples, keys: &self.keys };
        Ok((place, &mut self.state))
    }

    /// One turn of the level, up to a read, a bounded piece of work, or its end.
    fn turn<J: JoinConsumer, B: Admission>(&mut self, shape: &Shape<'_>, sink: &mut Sink<'_, J, B>) -> Result<Turn<C>> {
        let (place, state) = self.parts(shape)?;
        match (state, place.step.partner) {
            (LevelState::IntermediateMaterialized { resume }, StepPartner::Materialized(partner)) => {
                pair_materialized(place, partner, resume)
            },
            (LevelState::IntermediateTable(st), StepPartner::Table(table)) => st.turn(place, &table),
            (LevelState::TerminalMaterialized(st), StepPartner::Materialized(partner)) => st.turn(place, partner, sink),
            (LevelState::TerminalTable(st), StepPartner::Table(table)) => st.turn(place, &table, sink),
            _ => Err(invalid("Join level paired with another kind of partner")),
        }
    }
}

enum Awaiting<C> {
    None,
    IntermediateBatch { slot: usize, probes: Vec<JoinKey> },
    IntermediateRun { page_anchor: Option<C> },
    TerminalBatch { probes: Vec<JoinKey> },
    TerminalRun,
}

enum TraversalState<C> {
    BaseOnly {
        tuples: Tuples,
        _admission: HoldAdmission,
    },
    Running {
        levels: Vec<Level<C>>,
        awaiting: Awaiting<C>,
    },
    OverBound,
    Done,
}

/// The relations given before a step, and the steps that the plan named before it.
struct Named {
    given: u8,
    steps: u8,
}

/// The predicate of the base and those behind each step, all checked. That of the base reads the base alone.
fn split_stages(
    steps: usize, stages: &[TuplePredicate<TupleColumn>],
) -> Result<(&TuplePredicate<TupleColumn>, &[TuplePredicate<TupleColumn>])> {
    let miscounted = || invalid("Join traversal stages must equal steps.len() + 1");
    if !decide::stages_fit(steps, stages.len()) {
        return Err(miscounted());
    }
    let (base, behind) = stages.split_first().ok_or_else(miscounted)?;
    for stage in stages {
        stage.check()?;
    }
    if base.columns().into_iter().any(|column| column.relation != 0) {
        return Err(invalid("Stage 0 predicate may reference only base relation 0"));
    }
    Ok((base, behind))
}

/// Validates the parents, the order and the partners of the steps, and the columns of every predicate, before any partner is
/// read.
fn compile_plan<'a>(
    plan: &TraversalPlan<'a>, stages: &[TuplePredicate<TupleColumn>], types: &impl Fn(&TupleColumn) -> Option<ColumnType>,
) -> Result<Vec<StepCompiled<'a>>> {
    let mut named = Named { given: decide::with_relation(0, 0), steps: 0 };
    let mut compiled = Vec::with_capacity(plan.steps.len());
    for (spec, stage) in plan.steps.iter().zip(stages) {
        name_step(spec.step, plan.steps.len(), &mut named)?;
        compiled.push(compile_step(spec, named.given, types)?);
        if shows_right(spec.mode) {
            named.given = decide::with_relation(named.given, spec.step + 1);
        }
        if stage.columns().into_iter().any(|column| !decide::has_relation(named.given, column.relation)) {
            return Err(invalid("Staged predicate references an unavailable or non-emitting relation"));
        }
    }
    Ok(compiled)
}

/// Takes the relationship that a step names. No other step names it.
fn name_step(step: usize, steps: usize, named: &mut Named) -> Result<()> {
    if !decide::step_in_range(step, steps, MAX_RELATIONSHIPS) {
        return Err(invalid("Join step index out of range"));
    }
    if decide::has_relation(named.steps, step) {
        return Err(invalid("Duplicate join step index in traversal plan"));
    }
    named.steps = decide::with_relation(named.steps, step);
    Ok(())
}

fn compile_step<'a>(
    spec: &TraversalStepSpec<'a>, given: u8, types: &impl Fn(&TupleColumn) -> Option<ColumnType>,
) -> Result<StepCompiled<'a>> {
    check_partner(spec)?;
    for expr in spec.left_exprs {
        check_left_key(expr, given, types)?;
    }
    if spec.require_present.is_some_and(|relation| !decide::has_relation(given, relation)) {
        return Err(invalid("Join require_present references an unavailable or non-emitting relation"));
    }
    Ok(StepCompiled {
        step: spec.step,
        mode: spec.mode,
        left_exprs: spec.left_exprs,
        equality: spec.equality,
        require_present: spec.require_present,
        on_predicate: spec.on_predicate.map(|on| compile_on(on, spec.step + 1, given, types)).transpose()?.flatten(),
        partner: spec.partner,
    })
}

/// Refuses a step whose left keys do not fit its partner.
fn check_partner(spec: &TraversalStepSpec<'_>) -> Result<()> {
    let keys = spec.left_exprs.len();
    match spec.partner {
        StepPartner::Table(table) if decide::index_fits(keys, table.indexed_len, table.full_indexed, MAX_JOIN_KEYS) => Ok(()),
        StepPartner::Table(_) => Err(invalid("Invalid table join partner key configuration")),
        StepPartner::Materialized(partner) => check_materialized(partner.is_unkeyed(), keys),
    }
}

fn check_materialized(unkeyed: bool, keys: usize) -> Result<()> {
    if unkeyed && keys > 0 {
        return Err(invalid("Unkeyed materialized join must have empty left keys"));
    }
    if !unkeyed && !decide::keys_fit(keys, MAX_JOIN_KEYS) {
        return Err(invalid("Keyed materialized join names 1 to 8 left keys"));
    }
    Ok(())
}

/// Refuses a left key without an order, or one that reads a relation not given before.
fn check_left_key(
    expr: &ScalarExpr<TupleColumn>, given: u8, types: &impl Fn(&TupleColumn) -> Option<ColumnType>,
) -> Result<()> {
    expr.check().map_err(ScalarError::into_anomaly)?;
    let look = |named: &TupleColumn| KeyWithoutOrder::of_column(&named.field, &types(named)?);
    if let Some(refused) = KeyWithoutOrder::of_expr(expr, &look) { return Err(refused.into_anomaly()); }
    if expr.columns().into_iter().any(|column| !decide::has_relation(given, column.relation)) {
        return Err(invalid("Join left key expression references an unavailable or non-emitting relation"));
    }
    Ok(())
}

/// The ON of the step that joins `relation`, or `None` where it holds for every pair.
fn compile_on(
    on: &TuplePredicate<TupleColumn>, relation: usize, given: u8, types: &impl Fn(&TupleColumn) -> Option<ColumnType>,
) -> Result<Option<On>> {
    on.check()?;
    if on.columns().into_iter().any(|column| !decide::on_may_read(column.relation, relation, given)) {
        return Err(invalid("Join ON predicate references an unavailable or non-emitting relation"));
    }
    let can_fail = on.can_fail(&|named: &TupleColumn| Kind::of_type(types(named).as_ref()));
    Ok(on_pairs(on, Some(relation))?.map(|pred| On { pred, can_fail }))
}

/// A predicate over tuples as one over pairs, whose right rows are those of `right`. `None` where it holds for every pair.
fn on_pairs(predicate: &TuplePredicate<TupleColumn>, right: Option<usize>) -> Result<Option<TuplePredicate<Column>>> {
    if predicate.is_trivial() {
        return Ok(None);
    }
    let mapped = predicate.clone().map(&|named: TupleColumn| {
        if right == Some(named.relation) {
            Column { side: Side::Right, name: named.field }
        } else {
            Column { side: Side::Left, name: column(named.relation, &named.field) }
        }
    });
    mapped.check()?;
    Ok((!mapped.is_trivial()).then_some(mapped))
}

/// The state before the first step, with the base rows charged to the account of the traversal.
fn begin<C: Clone>(
    shape: &Shape<'_>, base_stage: &TuplePredicate<TupleColumn>, base_rows: Vec<JoinedRow>, base_hold: Hold,
) -> Result<TraversalState<C>> {
    if base_rows.is_empty() {
        return Ok(TraversalState::Done);
    }
    let mut admission = shape.account.scoped_admission();
    let tuples = Tuples::base(base_rows, &mut admission)?;
    drop(base_hold);
    if shape.steps.is_empty() {
        return Ok(TraversalState::BaseOnly { tuples, _admission: admission });
    }
    let tuples = tuples.retain_checked(base_stage, &mut admission)?;
    if tuples.rows().is_empty() {
        return Ok(TraversalState::Done);
    }
    let first = Level::open(0, tuples, admission, shape)?;
    Ok(TraversalState::Running { levels: vec![first], awaiting: Awaiting::None })
}

/// Passive bounded state machine traversing one base window through
/// `0..=MAX_RELATIONSHIPS` joined relationships into a [`JoinConsumer`].
///
/// Dropping `JoinTraversal` at any point (error, bound refusal, or async
/// cancellation) drops all stacked [`HoldAdmission`]s and in-flight [`Hold`]s,
/// releasing 100% of charged operator bytes automatically.
pub struct JoinTraversal<'a, C> {
    shape: Shape<'a>,
    consumer_validated: bool,
    state: TraversalState<C>,
}

impl<'a, C: Clone> JoinTraversal<'a, C> {
    /// Validate `plan`, ingest `base_rows` under `account` (dropping `base_hold`
    /// only after `Tuples::base` charges the new window), apply `stages[0]` when
    /// joins exist, and prepare the initial level. `types` gives the type of a column where it is known: a left key without
    /// an order is refused here, also where there is no row.
    pub fn open(
        base_rows: Vec<JoinedRow>,
        base_hold: Hold,
        plan: TraversalPlan<'a>,
        types: &impl Fn(&TupleColumn) -> Option<ColumnType>,
        account: Account,
    ) -> Result<Self> {
        if plan.steps.len() > MAX_RELATIONSHIPS {
            return Err(invalid("A join traversal supports at most 7 relationships"));
        }
        let (base_stage, step_stages) = split_stages(plan.steps.len(), plan.stages)?;
        let steps = compile_plan(&plan, step_stages, types)?;
        let last = step_stages.last().unwrap_or(base_stage);
        let final_stage = on_pairs(last, steps.last().map(|step| step.step + 1))?;
        let shape = Shape { steps, stages: plan.stages, final_stage, account };
        let state = begin(&shape, base_stage, base_rows, base_hold)?;
        Ok(Self { shape, consumer_validated: false, state })
    }

    /// Advance the traversal until it requires an authorized read, completes a
    /// bounded work step, hits `OverBound`, or finishes.
    pub fn advance(
        &mut self,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        self.validate(consumer)?;
        loop {
            match &self.state {
                TraversalState::Done => return Ok(TraversalAction::Done),
                TraversalState::OverBound => return Ok(TraversalAction::OverBound),
                TraversalState::BaseOnly { .. } => return self.fold_base(consumer, consumer_budget),
                TraversalState::Running { awaiting: Awaiting::None, .. } => {},
                TraversalState::Running { .. } => return Err(invalid("Join traversal is awaiting a read reply")),
            }
            if let Some(action) = self.step_top(consumer, consumer_budget)? {
                return Ok(action);
            }
        }
    }

    /// Checks the consumer against the last step, once.
    fn validate(&mut self, consumer: &impl JoinConsumer) -> Result<()> {
        if !self.consumer_validated {
            consumer.validate_for_traversal(self.shape.steps.last().map(|step| step.mode))?;
            self.consumer_validated = true;
        }
        Ok(())
    }

    /// Gives every base row to the consumer, where the plan joins nothing.
    fn fold_base(
        &mut self,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        let TraversalState::BaseOnly { tuples, _admission } = std::mem::replace(&mut self.state, TraversalState::Done) else {
            return Err(invalid("Missing traversal level"));
        };
        let mut sink = self.shape.sink(consumer, consumer_budget);
        for row in tuples.rows() {
            let Fold::Folded(()) = sink.give(row, None)? else {
                self.state = TraversalState::OverBound;
                return Ok(TraversalAction::OverBound);
            };
        }
        Ok(TraversalAction::Progress(StepProgress { pairs: tuples.rows().len(), ..StepProgress::default() }))
    }

    /// Supply the authorized result of a requested [`TraversalAction::ReadBatch`]
    /// and advance to the next action.
    pub fn supply_batch(
        &mut self,
        reply: BatchReply,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        if !decide::reply_fits(reply.keys.len(), reply.rows.len(), SIDE_LIMIT) {
            return Err(invalid("Invalid batched join reply"));
        }
        let TraversalState::Running { levels, awaiting } = &mut self.state else {
            return Err(invalid("Unexpected batch reply on inactive traversal"));
        };
        let awaited = std::mem::replace(awaiting, Awaiting::None);
        let level = levels.last_mut().ok_or_else(|| invalid("Missing traversal level"))?;
        let (place, state) = level.parts(&self.shape)?;
        let turn = match (awaited, state, place.step.partner) {
            (Awaiting::IntermediateBatch { slot, probes }, LevelState::IntermediateTable(st), _) => {
                st.take_batch(slot, &probes, reply)?;
                Turn::quiet()
            },
            (Awaiting::TerminalBatch { probes }, LevelState::TerminalTable(st), StepPartner::Table(table)) => {
                st.fold_batch(place, &table, &probes, reply, &mut self.shape.sink(consumer, consumer_budget))?
            },
            _ => return Err(invalid("Unexpected batch reply")),
        };
        self.finish(turn, consumer, consumer_budget)
    }

    /// Supply the authorized result of a requested [`TraversalAction::ReadRun`]
    /// and advance to the next action.
    pub fn supply_run(
        &mut self,
        reply: RunReply<C>,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        if reply.rows.len() > SIDE_LIMIT {
            return Err(invalid("Run reply exceeded SIDE_LIMIT"));
        }
        let TraversalState::Running { levels, awaiting } = &mut self.state else {
            return Err(invalid("Unexpected run reply on inactive traversal"));
        };
        let awaited = std::mem::replace(awaiting, Awaiting::None);
        let level = levels.last_mut().ok_or_else(|| invalid("Missing traversal level"))?;
        let (place, state) = level.parts(&self.shape)?;
        let turn = match (awaited, state, place.step.partner) {
            (Awaiting::IntermediateRun { page_anchor }, LevelState::IntermediateTable(st), _) => {
                st.take_page(place, page_anchor, reply)?;
                Turn::quiet()
            },
            (Awaiting::TerminalRun, LevelState::TerminalTable(st), StepPartner::Table(table)) => {
                st.fold_run(place, &table, reply, &mut self.shape.sink(consumer, consumer_budget))?
            },
            _ => return Err(invalid("Unexpected run reply")),
        };
        self.finish(turn, consumer, consumer_budget)
    }

    /// Execute one non-blocking transition on the top level.
    /// Returns `Ok(Some(action))` when yielding to the caller, or `Ok(None)`
    /// to continue stepping immediately.
    fn step_top(
        &mut self,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<Option<TraversalAction<C>>> {
        let TraversalState::Running { levels, .. } = &mut self.state else {
            return Ok(None);
        };
        let level = levels.last_mut().ok_or_else(|| invalid("Missing traversal level"))?;
        let turn = level.turn(&self.shape, &mut self.shape.sink(consumer, consumer_budget))?;
        self.settle(turn)
    }

    /// Settles the turn that a reply gave, and goes on where it has nothing to report.
    fn finish(
        &mut self,
        turn: Turn<C>,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        match self.settle(turn)? {
            Some(action) => Ok(action),
            None => self.advance(consumer, consumer_budget),
        }
    }

    /// Puts a turn of the top level into effect. A finished level is released before the next one takes its keys.
    fn settle(&mut self, turn: Turn<C>) -> Result<Option<TraversalAction<C>>> {
        let Turn { action, finished, child, awaits } = turn;
        if matches!(action, Some(TraversalAction::OverBound)) {
            self.state = TraversalState::OverBound;
            return Ok(action);
        }
        let TraversalState::Running { levels, awaiting } = &mut self.state else {
            return Err(invalid("Missing traversal level"));
        };
        *awaiting = awaits;
        if finished {
            levels.pop();
        }
        if let Some(Child { depth, tuples, admission }) = child {
            levels.push(Level::open(depth, tuples, admission, &self.shape)?);
        }
        if levels.is_empty() {
            self.state = TraversalState::Done;
        }
        Ok(action)
    }
}

/// Ordered right replies have the same frontier for borrowed scalar
/// probes and owned composite probes. Ties keep their input order.
pub(super) fn validate_batch_keys<K: Ord, P: std::borrow::Borrow<K>>(
    probes: &[P], keys: &[Option<K>], below: Option<&K>,
) -> Result<()> {
    let least = probes.first().ok_or_else(|| invalid("Batch reply supplied for empty probes"))?.borrow();
    if keys.len() > SIDE_LIMIT || !keys.is_sorted() {
        return Err(invalid("Invalid batch reply size or order"));
    }
    if below.is_some_and(|bound| bound < least) {
        return Err(invalid("Batch reply below bound precedes least requested probe"));
    }
    keys.iter().try_for_each(|key| check_batch_key(probes, key.as_ref(), below))
}

/// Refuses a key of a batch reply that was not asked for, or that the reply does not settle.
fn check_batch_key<K: Ord, P: std::borrow::Borrow<K>>(probes: &[P], key: Option<&K>, below: Option<&K>) -> Result<()> {
    let Some(key) = key else {
        return Err(invalid("Batch reply contains a null key"));
    };
    if probes.binary_search_by(|probe| probe.borrow().cmp(key)).is_err() {
        return Err(invalid("Batch reply key was not requested"));
    }
    if below.is_some_and(|bound| key >= bound) {
        return Err(invalid("Batch reply key is not strictly below its settled bound"));
    }
    Ok(())
}

/// Where the pairs of a last step go: through the last predicate to the consumer.
struct Sink<'s, J, B> {
    stage: Option<&'s TuplePredicate<Column>>,
    consumer: &'s mut J,
    budget: &'s mut B,
}

impl<J: JoinConsumer, B: Admission> Sink<'_, J, B> {
    /// Evaluate the final stage on one surviving terminal pair and forward passing pairs
    /// to the consumer. The caller has already counted this pair as folded work.
    fn give(&mut self, left: &JoinedRow, right: Option<&JoinedRow>) -> Result<Fold<()>> {
        if let Some(predicate) = self.stage {
            let read = |column: &Column| column.of(left, right);
            if !predicate.holds_checked(&read).map_err(ScalarError::into_anomaly)? {
                return Ok(Fold::Folded(()));
            }
        }
        self.consumer.accept(left, right, self.budget)
    }

    /// Gives what a match of a left row gives: the pair where the join shows its partner, and the row itself, once, where the
    /// join asks only for a match.
    fn give_match(&mut self, mode: Mode, left: &JoinedRow, right: &JoinedRow, first: bool) -> Result<Fold<()>> {
        match mode {
            Mode::Inner | Mode::Left => self.give(left, Some(right)),
            Mode::Semi if first => self.give(left, None),
            Mode::Semi | Mode::Anti => Ok(Fold::Folded(())),
        }
    }

    /// Folds the partners of a left row up to the one that decides it, and counts each in `folded`.
    fn fold_matches<'r>(
        &mut self, step: &StepCompiled<'_>, left: &JoinedRow, partners: impl Iterator<Item = Result<&'r JoinedRow>>,
        matched: &mut bool, folded: &mut usize,
    ) -> Result<Fold<()>> {
        for partner in partners {
            if !reads_on(step.mode, *matched, step.can_fail()) { break; }
            let partner = partner?;
            *folded += 1;
            if step.matches(left, partner)? {
                let first = !std::mem::replace(matched, true);
                let Fold::Folded(()) = self.give_match(step.mode, left, partner, first)? else {
                    return Ok(Fold::OverBound);
                };
            }
        }
        Ok(Fold::Folded(()))
    }

    /// Gives a left row alone at the end of its run, where no partner matched and the join gives such a row.
    fn fold_alone(&mut self, mode: Mode, left: &JoinedRow, matched: bool, ended: bool, folded: &mut usize) -> Result<Fold<()>> {
        if !ended || !decide::ends_alone(matched, left_alone(mode, false)) {
            return Ok(Fold::Folded(()));
        }
        *folded += 1;
        self.give(left, None)
    }

    /// Folds left rows with all their partners in `right`.
    fn fold_window<K: Ord>(
        &mut self, step: &StepCompiled<'_>, left: (&[Option<K>], &[&JoinedRow]), right: (&[Option<K>], &[JoinedRow]),
    ) -> Result<Fold<Receipt>> {
        let ((left_keys, left_rows), (right_keys, right_rows)) = (left, right);
        if !decide::reply_fits(left_keys.len(), left_rows.len(), SIDE_LIMIT)
            || !decide::reply_fits(right_keys.len(), right_rows.len(), SIDE_LIMIT)
        {
            return Err(invalid("Invalid terminal equality join window"));
        }
        let (stage, consumer) = (self.stage, &mut *self.consumer);
        with_scratch(&mut *self.budget, run_workspace(right_keys.len()), |budget| {
            let index = JoinMatches::new(left_keys, right_keys, JOIN_SCRATCH_BYTES);
            let mut sink = Sink { stage, consumer, budget };
            let mut enumerated = 0usize;
            for (ordinal, &row) in left_rows.iter().enumerate() {
                let Fold::Folded(()) = sink.fold_slot(step, row, &index.run(ordinal), right_rows, &mut enumerated)? else {
                    return Ok(Fold::OverBound);
                };
            }
            Ok(Fold::Folded(Receipt {
                strategy: index.strategy(),
                workspace_bytes: index.workspace_bytes(),
                enumerated,
                replayed: 0,
            }))
        })
    }

    /// Folds one left row with its whole run of partners in `rows`.
    fn fold_slot(
        &mut self, step: &StepCompiled<'_>, left: &JoinedRow, run: &Run<'_>, rows: &[JoinedRow], folded: &mut usize,
    ) -> Result<Fold<()>> {
        if !step.filtered() {
            return self.fold_known(step.mode, left, run, rows, folded);
        }
        let mut matched = false;
        let partners = (0..run.len()).map_while(|nth| run.get(nth)).map(|slot| entry(rows, slot));
        let Fold::Folded(()) = self.fold_matches(step, left, partners, &mut matched, folded)? else {
            return Ok(Fold::OverBound);
        };
        self.fold_alone(step.mode, left, matched, true, folded)
    }

    /// Folds one left row with its run, where each partner matches.
    fn fold_known(
        &mut self, mode: Mode, left: &JoinedRow, run: &Run<'_>, rows: &[JoinedRow], folded: &mut usize,
    ) -> Result<Fold<()>> {
        for nth in 0..emissions(mode, run.len()) {
            *folded += 1;
            let slot = if shows_right(mode) { run.get(nth) } else { None };
            let partner = slot.map(|slot| entry(rows, slot)).transpose()?;
            let Fold::Folded(()) = self.give(left, partner)? else {
                return Ok(Fold::OverBound);
            };
        }
        Ok(Fold::Folded(()))
    }

    /// Folds one page of the run that the `left` rows share, `before` rows into it. `matched` tells for each left row whether
    /// a partner passed the ON.
    fn fold_page(
        &mut self, step: &StepCompiled<'_>, left: &[&JoinedRow], partners: &[JoinedRow], before: usize, matched: &mut [bool],
        ended: bool,
    ) -> Result<Fold<usize>> {
        if !decide::run_fits(left.len(), partners.len(), matched.len(), SIDE_LIMIT) {
            return Err(invalid("Invalid terminal equality join run"));
        }
        if !step.filtered() {
            return self.fold_shared(step.mode, left, partners, alone_on_page(step.mode, before, partners.len(), ended));
        }
        let mut folded = 0usize;
        for (&row, matched) in left.iter().zip(matched) {
            let Fold::Folded(()) = self.fold_matches(step, row, partners.iter().map(Ok), matched, &mut folded)? else {
                return Ok(Fold::OverBound);
            };
            let Fold::Folded(()) = self.fold_alone(step.mode, row, *matched, ended, &mut folded)? else {
                return Ok(Fold::OverBound);
            };
        }
        Ok(Fold::Folded(folded))
    }

    /// Folds each left row with every partner of a page that the join shows, and before them `alone`.
    fn fold_shared(&mut self, mode: Mode, left: &[&JoinedRow], partners: &[JoinedRow], alone: bool) -> Result<Fold<usize>> {
        let shown = if shows_right(mode) { partners } else { &[] };
        let mut folded = 0usize;
        for &row in left {
            for partner in alone.then_some(None).into_iter().chain(shown.iter().map(Some)) {
                folded += 1;
                let Fold::Folded(()) = self.give(row, partner)? else {
                    return Ok(Fold::OverBound);
                };
            }
        }
        Ok(Fold::Folded(folded))
    }

    /// Folds the left rows that a batch reply settles.
    fn fold_settled(
        &mut self, step: &StepCompiled<'_>, settled: &[(Option<&JoinKey>, &JoinedRow)], reply: &BatchReply,
    ) -> Result<Fold<StepProgress>> {
        if settled.is_empty() {
            return Ok(Fold::Folded(StepProgress::default()));
        }
        let (keys, rows): (Vec<Option<&JoinKey>>, Vec<&JoinedRow>) = settled.iter().copied().unzip();
        let found: Vec<Option<&JoinKey>> = reply.keys.iter().map(Option::as_ref).collect();
        let Fold::Folded(receipt) = self.fold_window(step, (&keys, &rows), (&found, &reply.rows))? else {
            return Ok(Fold::OverBound);
        };
        Ok(Fold::Folded(StepProgress {
            pairs: receipt.enumerated,
            right_slots: found.len(),
            window_receipts: vec![receipt],
            ..StepProgress::default()
        }))
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        algebra::AccessPredicate, errors::SCALAR_OVERFLOW, filter::Compare, model::Value,
        query::{
            equijoin::{JoinKey, JoinedRow, KeyEquality, Mode}, join_chain::{column, MAX_RELATIONSHIPS, TupleColumn},
            tuple_expr::{ScalarExpr, ScalarOp}, tuple_predicate::{Operand, TuplePredicate}, Group,
        },
        workspace::fields_bytes,
    };
    use super::{
        BatchReply, JoinConsumer, JoinTraversal, RunReply, StepPartner, StepProgress, TablePartner,
        TraversalAction, TraversalPlan, TraversalStepSpec, WindowConsumer,
    };
    use crate::operators::{
        query::{
            equijoin::{Column, ComputedMeasure, Fold, JoinReduction, MaterializedRight, SIDE_LIMIT, Side},
            window::{PartitionWindow, WindowOrder, WindowSpec, WindowedRows},
        },
    };
    use crate::query::join_read::WindowOp;
    use crate::workspace::Account;
    use rtdb_value::error::{BusyKind, Kind, Result};

    fn row(fields: &[(&str, Value)]) -> JoinedRow {
        fields.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect()
    }

    fn text(s: &str) -> Value {
        Value::Utf8(s.to_owned())
    }

    fn col_expr(relation: usize, field: &str) -> ScalarExpr<TupleColumn> {
        ScalarExpr::Column(TupleColumn { relation, field: field.to_owned() })
    }

    fn side_col(side: Side, name: &str) -> ScalarExpr<Column> {
        ScalarExpr::Column(Column { side, name: name.to_owned() })
    }

    fn table_partner(full_indexed: bool, indexed_len: usize) -> TablePartner {
        TablePartner {
            full_indexed,
            indexed_len,
            access_predicate: AccessPredicate::PUBLIC,
            allow_cost_alternatives: true,
        }
    }

    /// Simulated right table sorted by key, answering `ReadBatch` and `ReadRun`
    /// under the caller's `Account` with configurable batch/run page limits.
    struct MockTable {
        entries: Vec<(JoinKey, JoinedRow)>,
        batch_limit: usize,
        run_limit: usize,
        batch_reads: usize,
        run_reads: usize,
    }

    impl MockTable {
        fn new(mut entries: Vec<(JoinKey, JoinedRow)>) -> Self {
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Self {
                entries,
                batch_limit: SIDE_LIMIT,
                run_limit: SIDE_LIMIT,
                batch_reads: 0,
                run_reads: 0,
            }
        }

        fn with_limits(mut self, batch_limit: usize, run_limit: usize) -> Self {
            self.batch_limit = batch_limit;
            self.run_limit = run_limit;
            self
        }

        fn batch(&mut self, probes: &[JoinKey], max_rows: usize, account: &Account) -> Result<BatchReply> {
            self.batch_reads += 1;
            let cap = self.batch_limit.min(max_rows);
            let mut matched: Vec<(JoinKey, JoinedRow)> = Vec::new();
            let mut truncated_below: Option<JoinKey> = None;
            for (k, r) in &self.entries {
                if probes.binary_search(k).is_ok() {
                    if matched.len() == cap {
                        // Incomplete batch: settle strictly below the last key seen.
                        let cutoff = matched.last().map(|(lk, _)| lk.clone()).unwrap_or_else(|| k.clone());
                        matched.retain(|(mk, _)| mk < &cutoff);
                        truncated_below = Some(cutoff);
                        break;
                    }
                    matched.push((k.clone(), r.clone()));
                }
            }
            let bytes: u64 = matched
                .iter()
                .map(|(k, r)| (k.held_bytes() + fields_bytes(r)) as u64)
                .sum();
            let hold = account.hold(bytes)?;
            let (keys, rows): (Vec<_>, Vec<_>) =
                matched.into_iter().map(|(k, r)| (Some(k), r)).unzip();
            Ok(BatchReply { keys, rows, below: truncated_below, hold })
        }

        fn run(
            &mut self,
            probe: &JoinKey,
            want: usize,
            continuation: Option<usize>,
            account: &Account,
        ) -> Result<RunReply<usize>> {
            self.run_reads += 1;
            let offset = continuation.unwrap_or(0);
            let all: Vec<&JoinedRow> = self
                .entries
                .iter()
                .filter(|(k, _)| k == probe)
                .map(|(_, r)| r)
                .collect();
            let take = want.min(self.run_limit);
            let end = offset.saturating_add(take).min(all.len());
            let rows: Vec<JoinedRow> = all[offset.min(all.len())..end].iter().map(|r| (*r).clone()).collect();
            let bytes: u64 = rows.iter().map(|r| fields_bytes(r) as u64).sum();
            let hold = account.hold(bytes)?;
            let next = (end < all.len()).then_some(end);
            Ok(RunReply { rows, next, hold })
        }
    }

    #[derive(Debug, Default)]
    struct DriveSummary {
        total_pairs: usize,
        run_reads: usize,
        run_pairs: usize,
        run_replayed: usize,
        right_slots: usize,
        window_receipts: usize,
        over_bound: bool,
    }

    fn drive(
        mut traversal: JoinTraversal<'_, usize>,
        tables: &mut [Option<MockTable>],
        account: &Account,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl rtdb_budget::admission::Admission,
        early_stop_after_progress: Option<usize>,
    ) -> Result<DriveSummary> {
        let mut summary = DriveSummary::default();
        let mut progress_steps = 0usize;
        let mut action = traversal.advance(consumer, consumer_budget)?;
        loop {
            match action {
                TraversalAction::ReadBatch { step, probes, max_rows, .. } => {
                    let reply = tables[step].as_mut().unwrap().batch(&probes, max_rows, account)?;
                    action = traversal.supply_batch(reply, consumer, consumer_budget)?;
                },
                TraversalAction::ReadRun { step, probe, want, continuation, .. } => {
                    let reply = tables[step].as_mut().unwrap().run(&probe, want, continuation, account)?;
                    action = traversal.supply_run(reply, consumer, consumer_budget)?;
                },
                TraversalAction::Progress(StepProgress {
                    pairs,
                    window_receipts,
                    run_reads,
                    run_pairs,
                    run_replayed,
                    right_slots,
                }) => {
                    summary.total_pairs += pairs;
                    summary.window_receipts += window_receipts.len();
                    summary.run_reads += run_reads;
                    summary.run_pairs += run_pairs;
                    summary.run_replayed += run_replayed;
                    summary.right_slots += right_slots;
                    progress_steps += 1;
                    if early_stop_after_progress.is_some_and(|cap| progress_steps >= cap) {
                        drop(traversal);
                        return Ok(summary);
                    }
                    action = traversal.advance(consumer, consumer_budget)?;
                },
                TraversalAction::OverBound => {
                    summary.over_bound = true;
                    return Ok(summary);
                },
                TraversalAction::Done => return Ok(summary),
            }
        }
    }

    fn run_agg(
        base: Vec<JoinedRow>,
        plan: TraversalPlan<'_>,
        tables: &mut [Option<MockTable>],
        by: Vec<ScalarExpr<Column>>,
        measures: Vec<ComputedMeasure>,
        limit: usize,
        account: &Account,
    ) -> Result<(Vec<Group>, DriveSummary)> {
        let last_mode = plan.steps.last().map_or(Mode::Left, |s| s.mode);
        let mut reduction = JoinReduction::new_expr(last_mode, by, measures, limit)?;
        let mut red_adm = account.scoped_admission();
        let base_bytes: u64 = base.iter().map(|r| fields_bytes(r) as u64).sum();
        let base_hold = account.hold(base_bytes)?;
        let traversal = JoinTraversal::open(base, base_hold, plan, &|_| None, account.clone())?;
        let summary = drive(traversal, tables, account, &mut reduction, &mut red_adm, None)?;
        let groups = reduction.finish_releasing(&mut red_adm);
        drop(red_adm);
        Ok((groups, summary))
    }

    fn run_win(
        base: Vec<JoinedRow>,
        plan: TraversalPlan<'_>,
        tables: &mut [Option<MockTable>],
        spec: WindowSpec<Column>,
        dim_exprs: &[ScalarExpr<Column>],
        account: &Account,
    ) -> Result<(WindowedRows, DriveSummary)> {
        let mut window = PartitionWindow::new(spec)?;
        let mut win_adm = account.scoped_admission();
        let base_bytes: u64 = base.iter().map(|r| fields_bytes(r) as u64).sum();
        let base_hold = account.hold(base_bytes)?;
        let traversal = JoinTraversal::open(base, base_hold, plan, &|_| None, account.clone())?;
        let mut consumer = WindowConsumer { window: &mut window, dim_exprs };
        let summary = drive(traversal, tables, account, &mut consumer, &mut win_adm, None)?;
        let Fold::Folded(rows) = window.finish(&mut win_adm)? else {
            return Ok((
                PartitionWindow::new(WindowSpec::<Column> {
                    partition: vec![],
                    order: vec![],
                    output_names: vec!["x".into()],
                    op: WindowOp::Deduplicate,
                    max_output_rows: 1,
                })?
                .finish(&mut account.scoped_admission())?
                .into_folded(),
                DriveSummary { over_bound: true, ..summary },
            ));
        };
        drop(win_adm);
        Ok((rows, summary))
    }

    trait FoldExt<T> {
        fn into_folded(self) -> T;
    }

    impl<T> FoldExt<T> for Fold<T> {
        fn into_folded(self) -> T {
            match self {
                Fold::Folded(v) => v,
                Fold::OverBound => panic!("expected Fold::Folded"),
            }
        }
    }

    /// No-join (`steps.is_empty()`): both aggregate and window consumers evaluate `stages[0]`
    /// once per row, count dropped pairs in `StepProgress::pairs` (`spec/read.allium:37`),
    /// and release 100% of operator bytes.
    #[test]
    fn no_join_serves_aggregate_and_window_and_counts_dropped_pairs() {
        let base = vec![
            row(&[("team", text("a")), ("score", Value::Int64(10))]),
            row(&[("team", text("a")), ("score", Value::Int64(5))]),
            row(&[("team", text("b")), ("score", Value::Int64(20))]),
        ];
        let stage0 = TuplePredicate::Compare {
            left: TupleColumn { relation: 0, field: "score".into() },
            op: Compare::Ge,
            right: Operand::Value(Value::Int64(10)),
        };
        let stages = [stage0];

        let account = Account::new(8 << 20);
        let (groups, agg_summary) = run_agg(
            base.clone(),
            TraversalPlan { steps: vec![], stages: &stages },
            &mut [],
            vec![side_col(Side::Left, "0.team")],
            vec![ComputedMeasure::Count],
            16,
            &account,
        )
        .unwrap();
        assert_eq!(agg_summary.total_pairs, 3);
        assert_eq!(groups, [
            Group { key: vec![text("a")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1)] },
        ]);
        assert_eq!(account.charged(), 0);

        let dim_exprs = [side_col(Side::Left, "0.team"), side_col(Side::Left, "0.score")];
        let spec = WindowSpec {
            partition: vec![side_col(Side::Left, "0.team")],
            order: vec![WindowOrder { expr: side_col(Side::Left, "0.score"), descending: true }],
            output_names: vec!["team".into(), "score".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 16,
        };
        let (windowed, win_summary) = run_win(
            base,
            TraversalPlan { steps: vec![], stages: &stages },
            &mut [],
            spec,
            &dim_exprs,
            &account,
        )
        .unwrap();
        assert_eq!(win_summary.total_pairs, 3);
        assert_eq!(windowed.len(), 2);
        assert_eq!(windowed.entries()[0].row, [text("a"), Value::Int64(10)]);
        assert_eq!(windowed.entries()[1].row, [text("b"), Value::Int64(20)]);
        assert_eq!(account.charged(), 0);
    }

    /// 7-step DAG (`MAX_RELATIONSHIPS = 7`) mixing Semi, Anti, Left (with unmatched null
    /// extension + presence-guarded composite Exact child), MaterializedRight with ON predicate,
    /// and a final hot-key Table partner across BOTH Aggregate and Window consumers.
    #[test]
    fn seven_step_dag_converges_across_aggregate_and_window() {
        let account = Account::new(16 << 20);
        let base = vec![
            row(&[("id", Value::Int64(1)), ("k", text("keep")), ("ban", text("ok")), ("p", text("p1"))]),
            row(&[("id", Value::Int64(2)), ("k", text("keep")), ("ban", text("ok")), ("p", text("missing"))]),
            row(&[("id", Value::Int64(3)), ("k", text("drop")), ("ban", text("ok")), ("p", text("p1"))]),
            row(&[("id", Value::Int64(4)), ("k", text("keep")), ("ban", text("banned")), ("p", text("p1"))]),
        ];

        // Step 0 (Semi): keeps k == "keep" (ids 1, 2, 4)
        let t0 = MockTable::new(vec![(JoinKey::new(vec![text("keep")]).unwrap(), row(&[]))]);
        // Step 1 (Anti): drops ban == "banned" (keeps ids 1, 2)
        let t1 = MockTable::new(vec![(JoinKey::new(vec![text("banned")]).unwrap(), row(&[]))]);
        // Step 2 (Left): matches p == "p1" (id 1 gets tag = Null, present; id 2 unmatched, absent!)
        let t2 = MockTable::new(vec![(JoinKey::new(vec![text("p1")]).unwrap(), row(&[("tag", Value::Null)]))]);
        // Step 3 (Left, composite Exact key (0.k, 3.tag) with require_present = Some(3)):
        // Matches id 1 ONLY (phantom Null match on unmatched id 2 is blocked by require_present!).
        let t3 = MockTable::new(vec![(
            JoinKey::new(vec![text("keep"), Value::Null]).unwrap(),
            row(&[("tier", text("gold"))]),
        )]);
        // Step 4 (Inner, MaterializedRight with ON predicate): multiplies surviving rows by 2
        let mut mat_adm = account.scoped_admission();
        let mat4 = MaterializedRight::new(
            vec![
                row(&[("k", text("keep")), ("w", Value::Int64(10))]),
                row(&[("k", text("keep")), ("w", Value::Int64(20))]),
                row(&[("k", text("keep")), ("w", Value::Int64(0))]), // rejected by ON w > 0
            ],
            &[ScalarExpr::Column("k".into())],
            &|_| None,
            KeyEquality::Standard,
            16,
            &mut mat_adm,
        )
        .unwrap();
        let on4 = TuplePredicate::Compare {
            left: TupleColumn { relation: 5, field: "w".into() },
            op: Compare::Gt,
            right: Operand::Value(Value::Int64(0)),
        };
        // Step 5 (Left, Materialized unkeyed non-equi ON 0.id <= 6.cap)
        let mat5 = MaterializedRight::new_unkeyed(
            vec![row(&[("cap", Value::Int64(1))])],
            16,
            &mut mat_adm,
        )
        .unwrap();
        let on5 = TuplePredicate::Compare {
            left: TupleColumn { relation: 0, field: "id".into() },
            op: Compare::Le,
            right: Operand::Column(TupleColumn { relation: 6, field: "cap".into() }),
        };
        // Step 6 (Inner, terminal Table): matches k == "keep" with 2 partners
        let t6 = MockTable::new(vec![
            (JoinKey::new(vec![text("keep")]).unwrap(), row(&[("bonus", Value::Int64(1))])),
            (JoinKey::new(vec![text("keep")]).unwrap(), row(&[("bonus", Value::Int64(2))])),
        ]);

        let e0 = [col_expr(0, "k")];
        let e1 = [col_expr(0, "ban")];
        let e2 = [col_expr(0, "p")];
        let e3 = [col_expr(0, "k"), col_expr(3, "tag")];
        let e4 = [col_expr(0, "k")];
        let e5: [ScalarExpr<TupleColumn>; 0] = [];
        let e6 = [col_expr(0, "k")];

        let steps = vec![
            TraversalStepSpec {
                step: 0, mode: Mode::Semi, left_exprs: &e0, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
            TraversalStepSpec {
                step: 1, mode: Mode::Anti, left_exprs: &e1, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
            TraversalStepSpec {
                step: 2, mode: Mode::Left, left_exprs: &e2, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
            TraversalStepSpec {
                step: 3, mode: Mode::Left, left_exprs: &e3, equality: KeyEquality::Exact,
                require_present: Some(3), on_predicate: None, partner: StepPartner::Table(table_partner(true, 2)),
            },
            TraversalStepSpec {
                step: 4, mode: Mode::Inner, left_exprs: &e4, equality: KeyEquality::Standard,
                require_present: None, on_predicate: Some(&on4), partner: StepPartner::Materialized(&mat4),
            },
            TraversalStepSpec {
                step: 5, mode: Mode::Left, left_exprs: &e5, equality: KeyEquality::Standard,
                require_present: None, on_predicate: Some(&on5), partner: StepPartner::Materialized(&mat5),
            },
            TraversalStepSpec {
                step: 6, mode: Mode::Inner, left_exprs: &e6, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
        ];
        assert_eq!(steps.len(), MAX_RELATIONSHIPS);
        let stages = vec![TuplePredicate::All(vec![]); MAX_RELATIONSHIPS + 1];

        let mut tables_agg = vec![Some(t0), Some(t1), Some(t2), Some(t3), None, None, Some(t6)];
        let (groups, _) = run_agg(
            base.clone(),
            TraversalPlan { steps: steps.clone(), stages: &stages },
            &mut tables_agg,
            vec![side_col(Side::Left, "0.id"), side_col(Side::Left, "4.tier"), side_col(Side::Left, "6.cap")],
            vec![
                ComputedMeasure::Count,
                ComputedMeasure::Sum(side_col(Side::Left, "5.w")),
                ComputedMeasure::Sum(side_col(Side::Right, "bonus")),
            ],
            16,
            &account,
        )
        .unwrap();
        // id=1: tier="gold", cap=1, 2 mat4 rows (10,20) x 2 t6 rows (1,2) = 4 pairs, sum(w)=60, sum(bonus)=6
        // id=2: tier=Null (presence guard prevented phantom match!), cap=Null, 4 pairs, sum(w)=60, sum(bonus)=6
        assert_eq!(groups, [
            Group {
                key: vec![Value::Int64(1), text("gold"), Value::Int64(1)],
                measures: vec![Value::Int64(4), Value::Int64(60), Value::Int64(6)],
            },
            Group {
                key: vec![Value::Int64(2), Value::Null, Value::Null],
                measures: vec![Value::Int64(4), Value::Int64(60), Value::Int64(6)],
            },
        ]);

        // Same 7-step DAG into PartitionWindow: rank top-1 per (0.id) by bonus DESC, w DESC.
        let mut tables_win = vec![
            Some(MockTable::new(vec![(JoinKey::new(vec![text("keep")]).unwrap(), row(&[]))])),
            Some(MockTable::new(vec![(JoinKey::new(vec![text("banned")]).unwrap(), row(&[]))])),
            Some(MockTable::new(vec![(JoinKey::new(vec![text("p1")]).unwrap(), row(&[("tag", Value::Null)]))])),
            Some(MockTable::new(vec![(JoinKey::new(vec![text("keep"), Value::Null]).unwrap(), row(&[("tier", text("gold"))]))])),
            None,
            None,
            Some(MockTable::new(vec![
                (JoinKey::new(vec![text("keep")]).unwrap(), row(&[("bonus", Value::Int64(1))])),
                (JoinKey::new(vec![text("keep")]).unwrap(), row(&[("bonus", Value::Int64(2))])),
            ])),
        ];
        let dim_exprs = [
            side_col(Side::Left, "0.id"),
            side_col(Side::Left, "4.tier"),
            side_col(Side::Left, "5.w"),
            side_col(Side::Right, "bonus"),
        ];
        let spec = WindowSpec {
            partition: vec![side_col(Side::Left, "0.id")],
            order: vec![
                WindowOrder { expr: side_col(Side::Right, "bonus"), descending: true },
                WindowOrder { expr: side_col(Side::Left, "5.w"), descending: true },
            ],
            output_names: vec!["id".into(), "tier".into(), "w".into(), "bonus".into()],
            op: WindowOp::Rank { per_partition_limit: Some(1) },
            max_output_rows: 16,
        };
        let (windowed, _) = run_win(
            base,
            TraversalPlan { steps, stages: &stages },
            &mut tables_win,
            spec,
            &dim_exprs,
            &account,
        )
        .unwrap();
        assert_eq!(windowed.len(), 2);
        assert_eq!(windowed.entries()[0].row, [Value::Int64(1), text("gold"), Value::Int64(20), Value::Int64(2)]);
        assert_eq!(windowed.entries()[1].row, [Value::Int64(2), Value::Null, Value::Int64(20), Value::Int64(2)]);
        drop(mat4);
        drop(mat5);
        drop(mat_adm);
        assert_eq!(account.charged(), 0);
    }

    /// Hot key fanout (> SIDE_LIMIT = 1024) flanked by cold keys `k1`, `k3`, and `k4`:
    /// verifies `Batch -> multi-page Run -> Batch` transition, exact pair counts,
    /// zero last-step materialization peak memory, and identical output for both consumers.
    #[test]
    fn hot_key_fanout_streams_without_materializing_final_pairs() {
        let hot_count = SIDE_LIMIT * 2 + 452; // 2,500 partners > SIDE_LIMIT
        let mut entries = Vec::with_capacity(hot_count + 7);
        for i in 0..2i64 {
            entries.push((JoinKey::new(vec![text("k1")]).unwrap(), row(&[("v", Value::Int64(i + 1)), ("pad", text(&"x".repeat(64)))])));
        }
        for _ in 0..hot_count {
            entries.push((JoinKey::new(vec![text("k2")]).unwrap(), row(&[("v", Value::Int64(1)), ("pad", text(&"p".repeat(64)))])));
        }
        for i in 0..3i64 {
            entries.push((JoinKey::new(vec![text("k3")]).unwrap(), row(&[("v", Value::Int64(10 + i)), ("pad", text(&"y".repeat(64)))])));
        }
        for i in 0..2i64 {
            entries.push((JoinKey::new(vec![text("k4")]).unwrap(), row(&[("v", Value::Int64(20 + i)), ("pad", text(&"z".repeat(64)))])));
        }

        let base = vec![
            row(&[("k", text("k4")), ("grp", text("g4"))]),
            row(&[("k", text("k3")), ("grp", text("g3"))]),
            row(&[("k", text("k2")), ("grp", text("g2"))]),
            row(&[("k", text("k1")), ("grp", text("g1"))]),
        ];
        let exprs = [col_expr(0, "k")];
        let steps = vec![TraversalStepSpec {
            step: 0,
            mode: Mode::Inner,
            left_exprs: &exprs,
            equality: KeyEquality::Standard,
            require_present: None,
            on_predicate: None,
            partner: StepPartner::Table(table_partner(true, 1)),
        }];
        let stages = [TuplePredicate::All(vec![]), TuplePredicate::All(vec![])];

        // Cap account well below what holding 2,500 extended tuples would require.
        let account = Account::new(2 << 20);
        let mut tables_agg = vec![Some(MockTable::new(entries.clone()).with_limits(SIDE_LIMIT, 600))];
        let (groups, summary) = run_agg(
            base.clone(),
            TraversalPlan { steps: steps.clone(), stages: &stages },
            &mut tables_agg,
            vec![side_col(Side::Left, "0.grp")],
            vec![ComputedMeasure::Count, ComputedMeasure::Sum(side_col(Side::Right, "v"))],
            16,
            &account,
        )
        .unwrap();
        assert_eq!(summary.run_reads, 5, "hot key k2 spanned 5 run pages (4x600 + 100)");
        assert_eq!(
            tables_agg[0].as_ref().unwrap().batch_reads,
            3,
            "initial batch (k1) + hot-key prove (k2) + trailing batch (k3, k4)"
        );
        assert_eq!(groups, [
            Group { key: vec![text("g1")], measures: vec![Value::Int64(2), Value::Int64(3)] },
            Group { key: vec![text("g2")], measures: vec![Value::Int64(hot_count as i64), Value::Int64(hot_count as i64)] },
            Group { key: vec![text("g3")], measures: vec![Value::Int64(3), Value::Int64(33)] },
            Group { key: vec![text("g4")], measures: vec![Value::Int64(2), Value::Int64(41)] },
        ]);
        assert_eq!(account.charged(), 0);
        assert!(account.peak() < (1 << 20), "terminal reduction never materialized all 2,500 pairs");

        // Same hot-key fanout into Window Deduplicate (O(1) per partition!).
        let mut tables_win = vec![Some(MockTable::new(entries).with_limits(SIDE_LIMIT, 600))];
        let dim_exprs = [side_col(Side::Left, "0.grp"), side_col(Side::Right, "v")];
        let spec = WindowSpec {
            partition: vec![side_col(Side::Left, "0.grp")],
            order: vec![WindowOrder { expr: side_col(Side::Right, "v"), descending: true }],
            output_names: vec!["grp".into(), "v".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 16,
        };
        let (windowed, win_summary) = run_win(
            base,
            TraversalPlan { steps, stages: &stages },
            &mut tables_win,
            spec,
            &dim_exprs,
            &account,
        )
        .unwrap();
        assert_eq!(win_summary.run_reads, 5);
        assert_eq!(tables_win[0].as_ref().unwrap().batch_reads, 3);
        assert_eq!(windowed.len(), 4);
        assert_eq!(windowed.entries()[0].row, [text("g1"), Value::Int64(2)]);
        assert_eq!(windowed.entries()[1].row, [text("g2"), Value::Int64(1)]);
        assert_eq!(windowed.entries()[2].row, [text("g3"), Value::Int64(12)]);
        assert_eq!(windowed.entries()[3].row, [text("g4"), Value::Int64(21)]);
        assert_eq!(account.charged(), 0);
    }

    /// Intermediate table step with `on_predicate` splitting across `SIDE_LIMIT` mid-run:
    /// verifies anchored `continuation + run_skip + matched_any` prevents O(N^2) replay
    /// and never emits a spurious unmatched `Left` row after a split.
    #[test]
    fn intermediate_filtered_hot_key_anchors_mid_run_without_spurious_left_null() {
        let total_right = SIDE_LIMIT + 150;
        let entries0: Vec<(JoinKey, JoinedRow)> = (0..total_right as i64)
            .map(|i| (JoinKey::new(vec![text("hot")]).unwrap(), row(&[("keep", Value::Bool(i % 2 == 0)), ("n", Value::Int64(i))])))
            .collect();
        let entries1 = vec![(JoinKey::new(vec![text("hot")]).unwrap(), row(&[("mult", Value::Int64(1))]))];

        // Two left rows probing "hot" produce 2 * (total_right / 2) > SIDE_LIMIT pairs on step 0.
        let base = vec![
            row(&[("k", text("hot")), ("id", Value::Int64(1))]),
            row(&[("k", text("hot")), ("id", Value::Int64(2))]),
            row(&[("k", text("none")), ("id", Value::Int64(3))]),
        ];
        let e0 = [col_expr(0, "k")];
        let e1 = [col_expr(0, "k")];
        let on0 = TuplePredicate::Compare {
            left: TupleColumn { relation: 1, field: "keep".into() },
            op: Compare::Eq,
            right: Operand::Value(Value::Bool(true)),
        };
        let steps = vec![
            TraversalStepSpec {
                step: 0, mode: Mode::Left, left_exprs: &e0, equality: KeyEquality::Standard,
                require_present: None, on_predicate: Some(&on0),
                partner: StepPartner::Table(table_partner(true, 1)),
            },
            TraversalStepSpec {
                step: 1, mode: Mode::Left, left_exprs: &e1, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None,
                partner: StepPartner::Table(table_partner(true, 1)),
            },
        ];
        let stages = vec![TuplePredicate::All(vec![]); 3];
        let account = Account::new(8 << 20);
        let mut tables = vec![
            Some(MockTable::new(entries0).with_limits(400, 300)),
            Some(MockTable::new(entries1)),
        ];
        let (groups, _) = run_agg(
            base,
            TraversalPlan { steps, stages: &stages },
            &mut tables,
            vec![side_col(Side::Left, "0.id")],
            vec![ComputedMeasure::Count],
            16,
            &account,
        )
        .unwrap();
        let expected_matched = (total_right as i64 + 1) / 2;
        assert_eq!(groups, [
            Group { key: vec![Value::Int64(1)], measures: vec![Value::Int64(expected_matched)] },
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(expected_matched)] },
            Group { key: vec![Value::Int64(3)], measures: vec![Value::Int64(1)] },
        ]);
        assert_eq!(account.charged(), 0);
    }

    /// Partial-indexed Semi/Anti terminal run returning multiple rows on one page
    /// succeeds cleanly and emits at most one tuple per left row.
    #[test]
    fn partial_indexed_semi_and_anti_terminal_runs_accept_multi_row_pages() {
        let entries = vec![
            (JoinKey::new(vec![text("hot"), Value::Int64(1)]).unwrap(), row(&[])),
            (JoinKey::new(vec![text("hot"), Value::Int64(1)]).unwrap(), row(&[])),
            (JoinKey::new(vec![text("hot"), Value::Int64(1)]).unwrap(), row(&[])),
        ];
        let base = vec![
            row(&[("a", text("hot")), ("b", Value::Int64(1))]),
            row(&[("a", text("hot")), ("b", Value::Int64(2))]),
        ];
        let exprs = [col_expr(0, "a"), col_expr(0, "b")];
        let stages = [TuplePredicate::All(vec![]), TuplePredicate::All(vec![])];
        let account = Account::new(4 << 20);

        for (mode, expected_b) in [(Mode::Semi, 1i64), (Mode::Anti, 2i64)] {
            let steps = vec![TraversalStepSpec {
                step: 0, mode, left_exprs: &exprs, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None,
                partner: StepPartner::Table(table_partner(false, 1)),
            }];
            let mut tables = vec![Some(MockTable::new(entries.clone()).with_limits(1, 10))];
            let (groups, _) = run_agg(
                base.clone(),
                TraversalPlan { steps, stages: &stages },
                &mut tables,
                vec![side_col(Side::Left, "0.b")],
                vec![ComputedMeasure::Count],
                16,
                &account,
            )
            .unwrap();
            assert_eq!(groups, [Group { key: vec![Value::Int64(expected_b)], measures: vec![Value::Int64(1)] }]);
        }
        assert_eq!(account.charged(), 0);
    }

    /// An ON that fails for one partner fails the query, before a match or behind it. The partners arrive in one page or one
    /// at a time, by batches or by runs, at the last step or before another one.
    #[test]
    fn an_on_that_fails_behind_a_match_fails_every_route() {
        let sum = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply { op: ScalarOp::Add, args: vec![col_expr(0, "n"), col_expr(1, "m")] },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        // No type is known here, so a comparison of an integer with a float is met only at its row.
        let kinds = TuplePredicate::Any(vec![
            TuplePredicate::Expr(ScalarExpr::Apply { op: ScalarOp::IsNull, args: vec![col_expr(1, "m")] }),
            TuplePredicate::Compare {
                left: TupleColumn { relation: 0, field: "n".into() },
                op: Compare::Lt,
                right: Operand::Column(TupleColumn { relation: 1, field: "m".into() }),
            },
        ]);
        let (int, float) = (Value::Int64, Value::Float64(crate::model::F64(1.5)));
        let cases = [
            (&sum, [int(1), int(i64::MAX)], true),
            (&sum, [int(i64::MAX), int(1)], true),
            (&sum, [int(1), int(2)], false),
            (&kinds, [Value::Null, float.clone()], true),
            (&kinds, [float, Value::Null], true),
            (&kinds, [Value::Null, int(2)], false),
        ];
        let base = vec![row(&[("k", text("k")), ("n", Value::Int64(1))])];
        let key = || JoinKey::new(vec![text("k")]).unwrap();
        let exprs = [col_expr(0, "k")];
        let stages = [TuplePredicate::All(vec![]), TuplePredicate::All(vec![]), TuplePredicate::All(vec![])];
        let account = Account::new(4 << 20);
        for mode in [Mode::Inner, Mode::Left, Mode::Semi, Mode::Anti] {
            for (on, partners, fails) in &cases {
                let entries: Vec<_> = partners.iter().map(|m| (key(), row(&[("m", m.clone())]))).collect();
                // A batch of one row can't settle a key of two, so the key is read as a run.
                for (batch, run) in [(SIDE_LIMIT, SIDE_LIMIT), (1, SIDE_LIMIT), (1, 1)] {
                    for more in [false, true] {
                        let mut steps = vec![TraversalStepSpec {
                            step: 0, mode, left_exprs: &exprs, equality: KeyEquality::Standard,
                            require_present: None, on_predicate: Some(*on),
                            partner: StepPartner::Table(table_partner(true, 1)),
                        }];
                        if more {
                            steps.push(TraversalStepSpec {
                                step: 1, mode: Mode::Left, left_exprs: &exprs, equality: KeyEquality::Standard,
                                require_present: None, on_predicate: None,
                                partner: StepPartner::Table(table_partner(true, 1)),
                            });
                        }
                        let mut tables = vec![
                            Some(MockTable::new(entries.clone()).with_limits(batch, run)),
                            Some(MockTable::new(vec![])),
                        ];
                        let answer = run_agg(
                            base.clone(),
                            TraversalPlan { steps, stages: &stages[..if more { 3 } else { 2 }] },
                            &mut tables, vec![], vec![ComputedMeasure::Count], 16, &account,
                        );
                        let at = format!("{mode:?} {partners:?} batch {batch} run {run} more {more}");
                        if *fails {
                            assert!(answer.is_err(), "{at}");
                        } else {
                            let rows = match mode { Mode::Inner | Mode::Left => 2, Mode::Semi => 1, Mode::Anti => 0 };
                            let groups = answer.unwrap().0;
                            let counted = groups.first().map_or(Value::Int64(0), |group| group.measures[0].clone());
                            assert_eq!(counted, Value::Int64(rows), "{at}");
                        }
                        assert_eq!(account.charged(), 0, "{at}");
                    }
                }
            }
        }
    }

    /// Cross-lane 01 x 05 overflow counterexample (`C01-1` / `C05-5`):
    /// `customer.points = i64::MAX`, `matching: customer.points + 1 > 0` staged at `stages[2]`.
    /// Without a matching item, BOTH join orders and BOTH aggregate & window return empty/zero.
    /// With a matching item (positive control), BOTH join orders and BOTH consumers raise SCALAR_OVERFLOW.
    #[test]
    fn overflow_counterexample_agrees_across_orders_and_consumers() {
        let orders = vec![row(&[("cid", text("c1")), ("sku", text("s1"))])];
        let customers = vec![(JoinKey::new(vec![text("c1")]).unwrap(), row(&[("points", Value::Int64(i64::MAX))]))];
        let overflow_pred = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![
                        col_expr(1, "points"),
                        ScalarExpr::Literal(Value::Int64(1)),
                    ],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        let stages = [
            TuplePredicate::All(vec![]),
            TuplePredicate::All(vec![]),
            overflow_pred,
        ];
        let e_cust = [col_expr(0, "cid")];
        let e_item = [col_expr(0, "sku")];
        let step_cust = TraversalStepSpec {
            step: 0, mode: Mode::Inner, left_exprs: &e_cust, equality: KeyEquality::Standard,
            require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
        };
        let step_item = TraversalStepSpec {
            step: 1, mode: Mode::Inner, left_exprs: &e_item, equality: KeyEquality::Standard,
            require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
        };

        let account = Account::new(4 << 20);
        for has_item in [false, true] {
            let items = if has_item {
                vec![(JoinKey::new(vec![text("s1")]).unwrap(), row(&[("qty", Value::Int64(1))]))]
            } else {
                vec![]
            };
            for steps in [vec![step_cust, step_item], vec![step_item, step_cust]] {
                let mut tables_agg = vec![Some(MockTable::new(customers.clone())), Some(MockTable::new(items.clone()))];
                let agg_res = run_agg(
                    orders.clone(),
                    TraversalPlan { steps: steps.clone(), stages: &stages },
                    &mut tables_agg,
                    vec![side_col(Side::Left, "0.cid")],
                    vec![ComputedMeasure::Count],
                    16,
                    &account,
                );
                let mut tables_win = vec![Some(MockTable::new(customers.clone())), Some(MockTable::new(items.clone()))];
                let dim_exprs = [side_col(Side::Left, "0.cid")];
                let spec = WindowSpec {
                    partition: vec![side_col(Side::Left, "0.cid")],
                    order: vec![],
                    output_names: vec!["cid".into()],
                    op: WindowOp::Deduplicate,
                    max_output_rows: 16,
                };
                let win_res = run_win(
                    orders.clone(),
                    TraversalPlan { steps, stages: &stages },
                    &mut tables_win,
                    spec,
                    &dim_exprs,
                    &account,
                );
                if has_item {
                    assert_eq!(agg_res.unwrap_err().code, SCALAR_OVERFLOW);
                    assert_eq!(win_res.unwrap_err().code, SCALAR_OVERFLOW);
                } else {
                    assert!(agg_res.unwrap().0.is_empty());
                    assert!(win_res.unwrap().0.is_empty());
                }
                assert_eq!(account.charged(), 0);
            }
        }
    }

    /// Fail-closed validation (`F07-07`): broken parent order, duplicate JoinReduction
    /// predicates, malformed batch replies, quota refusal, OverBound, and early stop drop
    /// all release 100% of held bytes.
    #[test]
    fn fail_closed_validation_quota_refusal_over_bound_and_early_stop_release_holds() {
        let account = Account::new(4 << 20);
        let base = vec![row(&[("k", text("a")), ("v", Value::Int64(1))])];

        // 1. Broken parent order: step 1 runs before step 0 but reads relation 1.
        let e0 = [col_expr(0, "k")];
        let e1_bad = [col_expr(1, "k")];
        let bad_steps = vec![
            TraversalStepSpec {
                step: 1, mode: Mode::Inner, left_exprs: &e1_bad, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
            TraversalStepSpec {
                step: 0, mode: Mode::Inner, left_exprs: &e0, equality: KeyEquality::Standard,
                require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
            },
        ];
        let stages3 = vec![TuplePredicate::All(vec![]); 3];
        assert!(JoinTraversal::<usize>::open(
            base.clone(),
            account.empty_hold(),
            TraversalPlan { steps: bad_steps, stages: &stages3 },
            &|_| None,
            account.clone(),
        )
        .is_err());

        // 2. Duplicate JoinReduction predicate refuses on advance.
        let mut bad_red = JoinReduction::new_expr(
            Mode::Left,
            vec![side_col(Side::Left, "0.k")],
            vec![ComputedMeasure::Count],
            8,
        )
        .unwrap()
        .matching(TuplePredicate::Compare {
            left: Column { side: Side::Left, name: column(0, "v") },
            op: Compare::Eq,
            right: Operand::Value(Value::Int64(1)),
        })
        .unwrap();
        let stages1 = [TuplePredicate::All(vec![])];
        let mut trav = JoinTraversal::<usize>::open(
            base.clone(),
            account.empty_hold(),
            TraversalPlan { steps: vec![], stages: &stages1 },
            &|_| None,
            account.clone(),
        )
        .unwrap();
        assert!(trav.advance(&mut bad_red, &mut account.scoped_admission()).is_err());
        drop(trav);
        assert_eq!(account.charged(), 0);

        // 3. Malformed BatchReply (key outside probes / regressed below) fails closed.
        let good_step = vec![TraversalStepSpec {
            step: 0, mode: Mode::Inner, left_exprs: &e0, equality: KeyEquality::Standard,
            require_present: None, on_predicate: None, partner: StepPartner::Table(table_partner(true, 1)),
        }];
        let stages2 = vec![TuplePredicate::All(vec![]); 2];
        // A left key whose type has no order refuses, also where there is no row.
        let listed = |_: &TupleColumn| Some(ColumnType::List(Box::new(ColumnType::Utf8)));
        let refused = JoinTraversal::<usize>::open(
            vec![], account.empty_hold(), TraversalPlan { steps: good_step.clone(), stages: &stages2 }, &listed, account.clone(),
        ).err().expect("a list is no join key");
        assert!(refused.to_string().contains('k'), "{refused}");
        let mut trav = JoinTraversal::<usize>::open(
            base.clone(),
            account.empty_hold(),
            TraversalPlan { steps: good_step.clone(), stages: &stages2 },
            &|_| None,
            account.clone(),
        )
        .unwrap();
        let mut red = JoinReduction::new_expr(Mode::Inner, vec![], vec![ComputedMeasure::Count], 8).unwrap();
        let mut adm = account.scoped_admission();
        let act = trav.advance(&mut red, &mut adm).unwrap();
        assert!(matches!(act, TraversalAction::ReadBatch { .. }));
        let bad_reply = BatchReply {
            keys: vec![Some(JoinKey::new(vec![text("unrequested")]).unwrap())],
            rows: vec![row(&[])],
            below: None,
            hold: account.empty_hold(),
        };
        assert!(trav.supply_batch(bad_reply, &mut red, &mut adm).is_err());
        drop(trav);
        drop(adm);
        assert_eq!(account.charged(), 0);

        // 4. Tight quota refusal releases 100% of bytes.
        let tight = Account::new(64);
        let wide_base = vec![row(&[("k", text(&"w".repeat(512)))])];
        let err = JoinTraversal::<usize>::open(
            wide_base,
            tight.empty_hold(),
            TraversalPlan { steps: vec![], stages: &stages1 },
            &|_| None,
            tight.clone(),
        )
        .err()
        .expect("a tight quota refuses the open");
        assert!(matches!(err.kind, Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!(tight.charged(), 0);

        // 5. OverBound stops cleanly and releases all stacked levels.
        let two_base = vec![
            row(&[("k", text("a")), ("g", text("g1"))]),
            row(&[("k", text("a")), ("g", text("g2"))]),
        ];
        let mut tables = vec![Some(MockTable::new(vec![(JoinKey::new(vec![text("a")]).unwrap(), row(&[]))]))];
        let (_, ob_summary) = run_agg(
            two_base.clone(),
            TraversalPlan { steps: good_step.clone(), stages: &stages2 },
            &mut tables,
            vec![side_col(Side::Left, "0.g")],
            vec![ComputedMeasure::Count],
            1, // limit = 1 -> second group hits OverBound!
            &account,
        )
        .unwrap();
        assert!(ob_summary.over_bound);
        assert_eq!(account.charged(), 0);

        // 6. Early stop mid-hot-key fanout drops traversal and releases 100% of bytes.
        let hot_entries: Vec<(JoinKey, JoinedRow)> = (0..500)
            .map(|i| (JoinKey::new(vec![text("a")]).unwrap(), row(&[("i", Value::Int64(i))])))
            .collect();
        let mut tables = vec![Some(MockTable::new(hot_entries).with_limits(50, 50))];
        let mut red = JoinReduction::new_expr(Mode::Inner, vec![], vec![ComputedMeasure::Count], 8).unwrap();
        let mut adm = account.scoped_admission();
        let trav = JoinTraversal::<usize>::open(
            base,
            account.empty_hold(),
            TraversalPlan { steps: good_step, stages: &stages2 },
            &|_| None,
            account.clone(),
        )
        .unwrap();
        let early = drive(trav, &mut tables, &account, &mut red, &mut adm, Some(2)).unwrap();
        assert!(early.run_reads >= 1);
        drop(adm);
        assert_eq!(account.charged(), 0);
    }
}
