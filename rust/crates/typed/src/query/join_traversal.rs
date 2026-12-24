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
use super::{
    equijoin::{
        self, Column, Fold, JoinKey, JoinReduction, JoinedRow, KeyEquality, KeyWithoutOrder, MAX_JOIN_KEYS,
        MaterializedRight, Mode, Receipt, Resume, SIDE_LIMIT, Side, alone_on_page, emissions, entry,
        eval_on_pair, left_alone, reads_on, shows_right,
    },
    join_chain::{MAX_RELATIONSHIPS, TupleColumn, Tuples, column},
    tuple_expr::{Kind, ScalarError, ScalarExpr},
    tuple_predicate::TuplePredicate,
    window::PartitionWindow,
};
use crate::{
    algebra::Disclosure,
    errors::INVALID_PREDICATE,
    model::{ColumnType, Value},
    planning::{
        JOIN_SCRATCH_BYTES, JoinMatches, ProbeAccess, ProbeInputs, plan_probe_access,
        run_workspace,
    },
    read::Admission,
    workspace::{Account, Hold, HoldAdmission, checked_fields_bytes, fields_bytes, with_scratch},
};
use rtdb_value::error::{Anomaly, Result};
use std::collections::BTreeSet;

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
        let forbid_right = !last_mode.is_some_and(shows_right);
        for expr in self.dim_exprs {
            expr.check().map_err(ScalarError::into_anomaly)?;
            if forbid_right && expr.columns().into_iter().any(|col| col.side == Side::Right) {
                return Err(invalid("Semi, anti, or base-only windows reference left columns only"));
            }
        }
        if forbid_right {
            for expr in self
                .window
                .spec()
                .partition
                .iter()
                .chain(self.window.spec().order.iter().map(|term| &term.expr))
            {
                if expr.columns().into_iter().any(|col| col.side == Side::Right) {
                    return Err(invalid("Semi, anti, or base-only windows reference left columns only"));
                }
            }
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
    pub disclosure: Disclosure,
    /// Whether cost-based probe-access diagnostics are permitted on this right table.
    pub allow_cost_alternatives: bool,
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

#[derive(Clone, Debug)]
pub(super) enum IntermediateFrontier<K> {
    All,
    From(K),
    After(K),
    Done,
}

impl<K: Ord + Clone> IntermediateFrontier<K> {
    pub(super) fn opened(least: &K, below: Option<&K>) -> (bool, Self) {
        match below {
            None => (true, Self::Done),
            Some(bound) if bound <= least => (false, Self::After(least.clone())),
            Some(bound) => (true, Self::From(bound.clone())),
        }
    }

    pub(super) fn admits(&self, key: &K) -> bool {
        match self {
            Self::All => true,
            Self::From(least) => key >= least,
            Self::After(hot) => key > hot,
            Self::Done => false,
        }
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
        self.from.as_ref().is_none_or(|from| from <= key)
            && self.below.as_ref().is_none_or(|below| key < below)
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
    frontier: IntermediateFrontier<JoinKey>,
    windows: [Option<BatchWindow>; 2],
    pairs: Vec<(usize, Option<JoinedRow>)>,
    pair_holds: Hold,
    progress: StepProgress,
}

impl<C> IntermediateTableState<C> {
    fn new(account: &Account) -> Self {
        Self {
            ordinal: 0,
            emitted: 0,
            run: None,
            run_skip: 0,
            matched_any: false,
            slice_started: false,
            plan: ProbeInputs::fresh(0, SIDE_LIMIT),
            frontier: IntermediateFrontier::All,
            windows: [None, None],
            pairs: Vec::new(),
            pair_holds: account.empty_hold(),
            progress: StepProgress::default(),
        }
    }
}

#[derive(PartialEq)]
enum TerminalPending {
    All,
    AtLeast(JoinKey),
    After(JoinKey),
}

impl TerminalPending {
    fn admits(&self, key: Option<&JoinKey>) -> bool {
        match (self, key) {
            (Self::All, _) => true,
            (Self::AtLeast(bound), Some(key)) => key >= bound,
            (Self::After(bound), Some(key)) => key > bound,
            (_, None) => false,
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

struct TerminalTableState<C> {
    pending: TerminalPending,
    access: ProbeAccess,
    inputs: ProbeInputs,
    active_run: Option<ActiveTerminalRun<C>>,
}

impl<C> TerminalTableState<C> {
    fn new() -> Self {
        Self {
            pending: TerminalPending::All,
            access: ProbeAccess::Batch,
            inputs: ProbeInputs::fresh(0, usize::MAX),
            active_run: None,
        }
    }
}

enum LevelState<C> {
    IntermediateMaterialized {
        resume: Resume,
    },
    IntermediateTable(IntermediateTableState<C>),
    TerminalMaterialized {
        next_ordinal: usize,
        run_offset: usize,
        matched: bool,
        reported_right_slots: bool,
    },
    TerminalTable(TerminalTableState<C>),
}

struct Level<C> {
    depth: usize,
    tuples: Tuples,
    keys: Vec<Option<JoinKey>>,
    _admission: HoldAdmission,
    state: LevelState<C>,
}

impl<C> Level<C> {
    fn open(
        depth: usize,
        mut tuples: Tuples,
        mut admission: HoldAdmission,
        step: &StepCompiled<'_>,
        is_terminal: bool,
        account: &Account,
    ) -> Result<Self> {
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
                LevelState::IntermediateTable(IntermediateTableState::new(account))
            },
            (true, StepPartner::Materialized(_)) => LevelState::TerminalMaterialized {
                next_ordinal: 0,
                run_offset: 0,
                matched: false,
                reported_right_slots: false,
            },
            (true, StepPartner::Table(_)) => LevelState::TerminalTable(TerminalTableState::new()),
        };
        Ok(Self { depth, tuples, keys, _admission: admission, state })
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

/// Passive bounded state machine traversing one base window through
/// `0..=MAX_RELATIONSHIPS` joined relationships into a [`JoinConsumer`].
///
/// Dropping `JoinTraversal` at any point (error, bound refusal, or async
/// cancellation) drops all stacked [`HoldAdmission`]s and in-flight [`Hold`]s,
/// releasing 100% of charged operator bytes automatically.
pub struct JoinTraversal<'a, C> {
    steps: Vec<StepCompiled<'a>>,
    stages: &'a [TuplePredicate<TupleColumn>],
    final_stage: Option<TuplePredicate<Column>>,
    last_mode: Option<Mode>,
    consumer_validated: bool,
    account: Account,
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
        if plan.stages.len() != plan.steps.len() + 1 {
            return Err(invalid("Join traversal stages must equal steps.len() + 1"));
        }
        let [base_stage, step_stages @ ..] = plan.stages else {
            return Err(invalid("Join traversal stages must equal steps.len() + 1"));
        };
        for stage in plan.stages {
            stage.check()?;
        }

        // Validate DAG parent/emission ordering, step uniqueness, partner bounds,
        // and stage column availability fail-closed before reading any partner.
        let mut emitted_mask: u8 = 1u8 << 0; // relation 0 (base) is always emitted
        let mut seen_steps: u8 = 0;

        for col in base_stage.columns() {
            if col.relation != 0 {
                return Err(invalid("Stage 0 predicate may reference only base relation 0"));
            }
        }

        let mut compiled = Vec::with_capacity(plan.steps.len());
        for (spec, stage) in plan.steps.iter().zip(step_stages) {
            if spec.step >= plan.steps.len() || spec.step >= MAX_RELATIONSHIPS {
                return Err(invalid("Join step index out of range"));
            }
            let step_bit = 1u8 << spec.step;
            if (seen_steps & step_bit) != 0 {
                return Err(invalid("Duplicate join step index in traversal plan"));
            }
            seen_steps |= step_bit;

            match spec.partner {
                StepPartner::Table(table) => {
                    if !(1..=MAX_JOIN_KEYS).contains(&spec.left_exprs.len())
                        || !(1..=MAX_JOIN_KEYS).contains(&table.indexed_len)
                        || table.indexed_len > spec.left_exprs.len()
                        || (table.full_indexed && table.indexed_len != spec.left_exprs.len())
                    {
                        return Err(invalid("Invalid table join partner key configuration"));
                    }
                },
                StepPartner::Materialized(mat) => {
                    if mat.is_unkeyed() {
                        if !spec.left_exprs.is_empty() {
                            return Err(invalid("Unkeyed materialized join must have empty left keys"));
                        }
                    } else if !(1..=MAX_JOIN_KEYS).contains(&spec.left_exprs.len()) {
                        return Err(invalid("Keyed materialized join names 1 to 8 left keys"));
                    }
                },
            }

            for expr in spec.left_exprs {
                expr.check().map_err(ScalarError::into_anomaly)?;
                let look = |named: &TupleColumn| KeyWithoutOrder::of_column(&named.field, &types(named)?);
                if let Some(refused) = KeyWithoutOrder::of_expr(expr, &look) { return Err(refused.into_anomaly()); }
                for col in expr.columns() {
                    if col.relation >= 8 || (emitted_mask & (1u8 << col.relation)) == 0 {
                        return Err(invalid(
                            "Join left key expression references an unavailable or non-emitting relation",
                        ));
                    }
                }
            }

            if let Some(req) = spec.require_present
                && (req >= 8 || (emitted_mask & (1u8 << req)) == 0)
            {
                return Err(invalid(
                    "Join require_present references an unavailable or non-emitting relation",
                ));
            }

            let step_rel = spec.step + 1;
            let on_predicate = match spec.on_predicate {
                None => None,
                Some(pred) => {
                    pred.check()?;
                    for col in pred.columns() {
                        let available = col.relation == step_rel
                            || (col.relation < 8 && (emitted_mask & (1u8 << col.relation)) != 0);
                        if !available {
                            return Err(invalid(
                                "Join ON predicate references an unavailable or non-emitting relation",
                            ));
                        }
                    }
                    let mapped = pred.clone().map(&|named: TupleColumn| {
                        if named.relation == step_rel {
                            Column { side: Side::Right, name: named.field }
                        } else {
                            Column { side: Side::Left, name: column(named.relation, &named.field) }
                        }
                    });
                    mapped.check()?;
                    let can_fail = pred.can_fail(&|named: &TupleColumn| Kind::of_type(types(named).as_ref()));
                    (!mapped.is_trivial()).then_some(On { pred: mapped, can_fail })
                },
            };

            if shows_right(spec.mode) {
                emitted_mask |= 1u8 << step_rel;
            }

            for col in stage.columns() {
                if col.relation >= 8 || (emitted_mask & (1u8 << col.relation)) == 0 {
                    return Err(invalid(
                        "Staged predicate references an unavailable or non-emitting relation",
                    ));
                }
            }

            compiled.push(StepCompiled {
                step: spec.step,
                mode: spec.mode,
                left_exprs: spec.left_exprs,
                equality: spec.equality,
                require_present: spec.require_present,
                on_predicate,
                partner: spec.partner,
            });
        }

        let last_rel = compiled.last().map(|s| s.step + 1);
        let last_mode = compiled.last().map(|s| s.mode);
        let raw_final = step_stages.last().unwrap_or(base_stage);
        let final_stage = if raw_final.is_trivial() {
            None
        } else {
            let mapped = raw_final.clone().map(&|named: TupleColumn| {
                if last_rel == Some(named.relation) {
                    Column { side: Side::Right, name: named.field }
                } else {
                    Column { side: Side::Left, name: column(named.relation, &named.field) }
                }
            });
            mapped.check()?;
            (!mapped.is_trivial()).then_some(mapped)
        };

        if base_rows.is_empty() {
            drop(base_hold);
            return Ok(Self {
                steps: compiled,
                stages: plan.stages,
                final_stage,
                last_mode,
                consumer_validated: false,
                account,
                state: TraversalState::Done,
            });
        }

        let mut base_admission = account.scoped_admission();
        let base_tuples = Tuples::base(base_rows, &mut base_admission)?;
        drop(base_hold);

        let state = if let Some(first_step) = compiled.first() {
            let base_tuples = base_tuples.retain_checked(base_stage, &mut base_admission)?;
            if base_tuples.rows().is_empty() {
                drop(base_tuples);
                drop(base_admission);
                TraversalState::Done
            } else {
                let first_level = Level::open(
                    0,
                    base_tuples,
                    base_admission,
                    first_step,
                    compiled.len() == 1,
                    &account,
                )?;
                TraversalState::Running { levels: vec![first_level], awaiting: Awaiting::None }
            }
        } else {
            TraversalState::BaseOnly { tuples: base_tuples, _admission: base_admission }
        };

        Ok(Self {
            steps: compiled,
            stages: plan.stages,
            final_stage,
            last_mode,
            consumer_validated: false,
            account,
            state,
        })
    }

    /// Advance the traversal until it requires an authorized read, completes a
    /// bounded work step, hits `OverBound`, or finishes.
    pub fn advance(
        &mut self,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        if !self.consumer_validated {
            consumer.validate_for_traversal(self.last_mode)?;
            self.consumer_validated = true;
        }

        loop {
            match &mut self.state {
                TraversalState::Done => return Ok(TraversalAction::Done),
                TraversalState::OverBound => return Ok(TraversalAction::OverBound),
                TraversalState::BaseOnly { .. } => {
                    let TraversalState::BaseOnly { tuples, _admission } =
                        std::mem::replace(&mut self.state, TraversalState::Done)
                    else {
                        return Err(invalid("Missing traversal level"));
                    };
                    let mut pairs = 0usize;
                    for row in tuples.rows() {
                        pairs += 1;
                        if matches!(
                            emit_terminal_pair(
                                self.final_stage.as_ref(),
                                row,
                                None,
                                consumer,
                                consumer_budget,
                            )?,
                            Fold::OverBound
                        ) {
                            drop(tuples);
                            drop(_admission);
                            self.state = TraversalState::OverBound;
                            return Ok(TraversalAction::OverBound);
                        }
                    }
                    drop(tuples);
                    drop(_admission);
                    return Ok(TraversalAction::Progress(StepProgress {
                        pairs,
                        ..StepProgress::default()
                    }));
                },
                TraversalState::Running { awaiting, .. } => {
                    if !matches!(awaiting, Awaiting::None) {
                        return Err(invalid("Join traversal is awaiting a read reply"));
                    }
                },
            }

            // Drive the top level of the stack.
            let action = self.step_top(consumer, consumer_budget)?;
            if let Some(action) = action {
                return Ok(action);
            }
        }
    }

    /// Supply the authorized result of a requested [`TraversalAction::ReadBatch`]
    /// and advance to the next action.
    pub fn supply_batch(
        &mut self,
        reply: BatchReply,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<TraversalAction<C>> {
        if reply.keys.len() != reply.rows.len() || reply.rows.len() > SIDE_LIMIT {
            return Err(invalid("Invalid batched join reply"));
        }
        let TraversalState::Running { levels, awaiting } = &mut self.state else {
            return Err(invalid("Unexpected batch reply on inactive traversal"));
        };
        let awaiting_state = std::mem::replace(awaiting, Awaiting::None);
        match awaiting_state {
            Awaiting::IntermediateBatch { slot, probes } => {
                validate_batch_keys(&probes, &reply.keys, reply.below.as_ref())?;
                let least = probes.first().ok_or_else(|| invalid("Batch reply supplied for empty probes"))?.clone();
                let (settled_any, next_frontier) = IntermediateFrontier::opened(&least, reply.below.as_ref());
                let level = levels.last_mut().ok_or_else(|| invalid("Missing traversal level"))?;
                let LevelState::IntermediateTable(st) = &mut level.state else {
                    return Err(invalid("Batch reply mismatched intermediate table level"));
                };
                st.progress.right_slots += reply.rows.len();
                st.plan.batched(settled_any);
                st.frontier = next_frontier;
                *st.windows.get_mut(slot).ok_or_else(|| invalid("Missing join window"))? = Some(BatchWindow {
                    from: Some(least),
                    keys: reply.keys,
                    rows: reply.rows,
                    below: reply.below,
                    _hold: reply.hold,
                });
                self.advance(consumer, consumer_budget)
            },
            Awaiting::TerminalBatch { probes } => {
                validate_batch_keys(&probes, &reply.keys, reply.below.as_ref())?;
                let first = probes.first().ok_or_else(|| invalid("Batch reply supplied for empty probes"))?;
                let (finished_level, progress) = {
                    let level = levels.last_mut().ok_or_else(|| invalid("Missing terminal level"))?;
                    let depth = level.depth;
                    let step = entry(&self.steps, depth)?;
                    let StepPartner::Table(table) = step.partner else {
                        return Err(invalid("Terminal batch reply mismatched table partner"));
                    };
                    let LevelState::TerminalTable(st) = &mut level.state else {
                        return Err(invalid("Batch reply mismatched terminal table level"));
                    };
                    let rows = level.tuples.rows();
                    let keys = &level.keys;
                    let settled: Vec<(Option<&JoinKey>, &JoinedRow)> = keys
                        .iter()
                        .map(Option::as_ref)
                        .zip(rows)
                        .filter(|&(key, _)| {
                            st.pending.admits(key)
                                && key
                                    .is_none_or(|k| reply.below.as_ref().is_none_or(|b| k < b))
                        })
                        .collect();
                    let settled_any = settled.iter().any(|(key, _)| key.is_some());
                    if let Some(ref below) = reply.below {
                        let valid_progress = if settled_any { first < below } else { first == below };
                        if !valid_progress {
                            return Err(invalid("Batch reply below bound failed forward progress"));
                        }
                    }
                    let mut progress = StepProgress::default();
                    let BatchReply { keys: found_keys, rows: right_rows, below, hold } = reply;
                    if !settled.is_empty() {
                        let window_keys: Vec<Option<&JoinKey>> =
                            settled.iter().map(|&(key, _)| key).collect();
                        let window_rows: Vec<&JoinedRow> =
                            settled.iter().map(|&(_, row)| row).collect();
                        let right_keys: Vec<Option<&JoinKey>> =
                            found_keys.iter().map(Option::as_ref).collect();
                        let fold = fold_terminal_window(
                            step.mode,
                            step.on_predicate.as_ref(),
                            self.final_stage.as_ref(),
                            (&window_keys, &window_rows),
                            (&right_keys, &right_rows),
                            JOIN_SCRATCH_BYTES,
                            consumer,
                            consumer_budget,
                        )?;
                        drop(hold);
                        match fold {
                            Fold::OverBound => {
                                self.state = TraversalState::OverBound;
                                return Ok(TraversalAction::OverBound);
                            },
                            Fold::Folded(receipt) => {
                                progress.pairs = receipt.enumerated;
                                progress.right_slots = right_keys.len();
                                progress.window_receipts.push(receipt);
                            },
                        }
                    } else {
                        drop(hold);
                    }

                    let finished_level = match below {
                        None => true,
                        Some(below) => {
                            st.inputs.batched(settled_any);
                            st.pending = TerminalPending::AtLeast(below);
                            st.inputs.unsettled = keys
                                .iter()
                                .flatten()
                                .filter(|k| st.pending.admits(Some(*k)))
                                .collect::<BTreeSet<_>>()
                                .len();
                            st.access = plan_probe_access(
                                st.inputs,
                                &table.disclosure,
                                table.allow_cost_alternatives,
                            )
                            .plan;
                            false
                        },
                    };
                    (finished_level, progress)
                };

                if finished_level {
                    levels.pop();
                    if levels.is_empty() {
                        self.state = TraversalState::Done;
                    }
                }

                if progress.pairs > 0
                    || progress.right_slots > 0
                    || !progress.window_receipts.is_empty()
                {
                    Ok(TraversalAction::Progress(progress))
                } else {
                    self.advance(consumer, consumer_budget)
                }
            },
            Awaiting::None | Awaiting::IntermediateRun { .. } | Awaiting::TerminalRun => {
                Err(invalid("Unexpected batch reply"))
            },
        }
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
        let awaiting_state = std::mem::replace(awaiting, Awaiting::None);
        match awaiting_state {
            Awaiting::IntermediateRun { page_anchor } => {
                let level = levels.last_mut().ok_or_else(|| invalid("Missing traversal level"))?;
                let depth = level.depth;
                let step = entry(&self.steps, depth)?;
                let LevelState::IntermediateTable(st) = &mut level.state else {
                    return Err(invalid("Run reply mismatched intermediate table level"));
                };
                st.progress.run_reads += 1;
                let RunReply { rows: found, mut next, hold: mut page_hold } = reply;
                let page_len = found.len();

                if st.run_skip > 0 && page_len <= st.run_skip {
                    st.progress.run_replayed += page_len;
                    st.run_skip -= page_len;
                    drop(found);
                    drop(page_hold);
                    match next {
                        Some(next_cur) => {
                            st.run = Some(next_cur);
                        },
                        None => {
                            if st.run_skip > 0 {
                                return Err(invalid("Stale join run skip past end of run"));
                            }
                            if !st.matched_any
                                && st.emitted == 0
                                && left_alone(step.mode, false)
                            {
                                st.pairs.push((st.ordinal, None));
                                st.progress.run_pairs += 1;
                            }
                            st.plan.ran();
                            st.ordinal += 1;
                            st.emitted = 0;
                            st.run = None;
                            st.run_skip = 0;
                            st.matched_any = false;
                        },
                    }
                    return self.advance(consumer, consumer_budget);
                }

                let skip = st.run_skip;
                if skip > 0 {
                    st.progress.run_replayed += skip;
                    st.run_skip = 0;
                }

                let left_row = entry(level.tuples.rows(), st.ordinal)?;
                let can_fail = step.on_predicate.as_ref().is_some_and(|on| on.can_fail);
                let mut settled_ordinal = false;
                let mut split_mid_page = false;

                for (idx, row) in found.into_iter().enumerate() {
                    if idx < skip {
                        continue;
                    }
                    let matched = match step.on_predicate.as_ref() {
                        Some(on) => eval_on_pair(&on.pred, left_row, &row)?,
                        None => true,
                    };
                    if !matched {
                        continue;
                    }
                    let first = !st.matched_any;
                    st.matched_any = true;
                    match step.mode {
                        Mode::Inner | Mode::Left => {
                            let row_bytes = fields_bytes(&row) as u64;
                            let row_hold = page_hold.split(row_bytes.min(page_hold.bytes()));
                            st.pair_holds.absorb(row_hold);
                            st.pairs.push((st.ordinal, Some(row)));
                            st.emitted += 1;
                            st.progress.run_pairs += 1;
                            if st.pairs.len() == SIDE_LIMIT {
                                if idx + 1 < page_len {
                                    st.run = page_anchor;
                                    st.run_skip = idx + 1;
                                    split_mid_page = true;
                                } else if let Some(next_cur) = next.take() {
                                    st.run = Some(next_cur);
                                    st.run_skip = 0;
                                    split_mid_page = true;
                                } else {
                                    settled_ordinal = true;
                                }
                                break;
                            }
                        },
                        Mode::Semi if first => {
                            st.pairs.push((st.ordinal, None));
                            st.progress.run_pairs += 1;
                        },
                        Mode::Semi | Mode::Anti => {},
                    }
                    if !reads_on(step.mode, true, can_fail) {
                        settled_ordinal = true;
                        break;
                    }
                }
                drop(page_hold);

                if settled_ordinal {
                    st.plan.ran();
                    st.ordinal += 1;
                    st.emitted = 0;
                    st.run = None;
                    st.run_skip = 0;
                    st.matched_any = false;
                } else if !split_mid_page {
                    match next {
                        Some(next_cur) => {
                            st.run = Some(next_cur);
                            st.run_skip = 0;
                        },
                        None => {
                            if !st.matched_any
                                && st.emitted == 0
                                && left_alone(step.mode, false)
                            {
                                st.pairs.push((st.ordinal, None));
                                st.progress.run_pairs += 1;
                            }
                            st.plan.ran();
                            st.ordinal += 1;
                            st.emitted = 0;
                            st.run = None;
                            st.run_skip = 0;
                            st.matched_any = false;
                        },
                    }
                }

                self.advance(consumer, consumer_budget)
            },
            Awaiting::TerminalRun => {
                let (pairs, finished_level, over_bound) = {
                    let level = levels.last_mut().ok_or_else(|| invalid("Missing terminal level"))?;
                    let depth = level.depth;
                    let step = entry(&self.steps, depth)?;
                    let StepPartner::Table(table) = step.partner else {
                        return Err(invalid("Terminal run reply mismatched table partner"));
                    };
                    let LevelState::TerminalTable(st) = &mut level.state else {
                        return Err(invalid("Run reply mismatched terminal table level"));
                    };
                    let existence = !shows_right(step.mode);
                    let has_on = step.on_predicate.is_some();
                    let RunReply { rows: partners, next, hold } = reply;
                    let found_len = partners.len();

                    let (fold, ended) = {
                        let active = st
                            .active_run
                            .as_mut()
                            .ok_or_else(|| invalid("Missing active terminal run"))?;
                        let hot_rows: Vec<&JoinedRow> = active
                            .hot_slots
                            .iter()
                            .map(|&slot| entry(level.tuples.rows(), slot))
                            .collect::<Result<_>>()?;
                        let res = if has_on {
                            let done = next.is_none();
                            let fold = fold_terminal_run_matched(
                                step.mode,
                                step.on_predicate.as_ref(),
                                self.final_stage.as_ref(),
                                &hot_rows,
                                &partners,
                                &mut active.matched,
                                done,
                                consumer,
                                consumer_budget,
                            )?;
                            let can_fail = step.on_predicate.as_ref().is_some_and(|on| on.can_fail);
                            let ended = done || (existence && active.matched.iter().all(|&m| !reads_on(step.mode, m, can_fail)));
                            (fold, ended)
                        } else {
                            let done = next.is_none() || (existence && found_len > 0);
                            let fold = fold_terminal_run(
                                step.mode,
                                self.final_stage.as_ref(),
                                &hot_rows,
                                &partners,
                                active.before,
                                done,
                                consumer,
                                consumer_budget,
                            )?;
                            (fold, done)
                        };
                        active.before += found_len;
                        res
                    };
                    drop(hold);

                    match fold {
                        Fold::OverBound => (0, false, true),
                        Fold::Folded(pairs) => {
                            let finished_level = if ended {
                                let active = st
                                    .active_run
                                    .take()
                                    .ok_or_else(|| invalid("Missing active terminal run"))?;
                                st.inputs.ran();
                                st.pending = TerminalPending::After(active.probe);
                                st.inputs.unsettled = level
                                    .keys
                                    .iter()
                                    .flatten()
                                    .filter(|k| st.pending.admits(Some(*k)))
                                    .collect::<BTreeSet<_>>()
                                    .len();
                                st.access = plan_probe_access(
                                    st.inputs,
                                    &table.disclosure,
                                    table.allow_cost_alternatives,
                                )
                                .plan;
                                st.inputs.unsettled == 0
                            } else {
                                st.active_run
                                    .as_mut()
                                    .ok_or_else(|| invalid("Missing active terminal run"))?
                                    .continuation = next;
                                false
                            };
                            (pairs, finished_level, false)
                        },
                    }
                };

                if over_bound {
                    self.state = TraversalState::OverBound;
                    return Ok(TraversalAction::OverBound);
                }
                if finished_level {
                    levels.pop();
                    if levels.is_empty() {
                        self.state = TraversalState::Done;
                    }
                }

                Ok(TraversalAction::Progress(StepProgress {
                    pairs,
                    run_reads: 1,
                    run_pairs: pairs,
                    ..StepProgress::default()
                }))
            },
            Awaiting::None | Awaiting::IntermediateBatch { .. } | Awaiting::TerminalBatch { .. } => {
                Err(invalid("Unexpected run reply"))
            },
        }
    }

    /// Execute one non-blocking transition on the top of `levels`.
    /// Returns `Ok(Some(action))` when yielding to the caller, or `Ok(None)`
    /// to continue stepping immediately.
    fn step_top(
        &mut self,
        consumer: &mut impl JoinConsumer,
        consumer_budget: &mut impl Admission,
    ) -> Result<Option<TraversalAction<C>>> {
        let TraversalState::Running { levels, awaiting } = &mut self.state else {
            return Ok(None);
        };
        let Some(level) = levels.last_mut() else {
            self.state = TraversalState::Done;
            return Ok(Some(TraversalAction::Done));
        };
        let depth = level.depth;
        let step = entry(&self.steps, depth)?;
        let slots = level.tuples.rows().len();

        match &mut level.state {
            LevelState::IntermediateMaterialized { resume } => {
                let StepPartner::Materialized(mat) = step.partner else {
                    return Err(invalid("IntermediateMaterialized paired with non-materialized partner"));
                };
                if resume.left >= slots {
                    levels.pop();
                    return Ok(None);
                }
                let page = if mat.is_unkeyed() || step.on_predicate.is_some() {
                    mat.page_pairs_filtered(
                        step.mode,
                        &level.keys,
                        level.tuples.rows(),
                        step.on_predicate.as_ref().map(|on| &on.pred),
                        *resume,
                        SIDE_LIMIT,
                    )?
                } else {
                    mat.page_pairs(step.mode, &level.keys, *resume, SIDE_LIMIT)?
                };
                let exhausted = match page.resume {
                    Some(next_resume) => {
                        *resume = next_resume;
                        false
                    },
                    None => {
                        *resume = Resume { left: slots, emitted: 0 };
                        true
                    },
                };
                let pair_refs: Vec<(usize, Option<&JoinedRow>)> = page
                    .pairs
                    .iter()
                    .map(|pair| Ok((pair.left, pair.right.map(|slot| entry(mat.rows(), slot)).transpose()?)))
                    .collect::<Result<_>>()?;
                let pairs_count = pair_refs.len();
                let mut next_admission = self.account.scoped_admission();
                let child_tuples =
                    level.tuples.extend_refs(step.step + 1, &pair_refs, &mut next_admission)?;
                let child_tuples =
                    child_tuples.retain_checked(entry(self.stages, depth + 1)?, &mut next_admission)?;
                if exhausted {
                    levels.pop();
                }
                if !child_tuples.rows().is_empty() {
                    let child = Level::open(
                        depth + 1,
                        child_tuples,
                        next_admission,
                        entry(&self.steps, depth + 1)?,
                        depth + 2 == self.steps.len(),
                        &self.account,
                    )?;
                    levels.push(child);
                }
                Ok(Some(TraversalAction::Progress(StepProgress {
                    pairs: pairs_count,
                    window_receipts: vec![page.receipt],
                    ..StepProgress::default()
                })))
            },

            LevelState::IntermediateTable(st) => {
                let StepPartner::Table(table) = step.partner else {
                    return Err(invalid("IntermediateTable paired with non-table partner"));
                };
                let existence = !shows_right(step.mode);
                let has_on = step.on_predicate.is_some();

                loop {
                    if st.pairs.len() >= SIDE_LIMIT || st.ordinal >= slots {
                        // Release batch window holds BEFORE extending into the child level.
                        st.windows = [None, None];
                        st.slice_started = false;
                        st.frontier = IntermediateFrontier::All;
                        st.plan = ProbeInputs::fresh(0, SIDE_LIMIT);

                        let raw_pairs = std::mem::take(&mut st.pairs);
                        let pair_holds = st.pair_holds.take();
                        let mut progress = std::mem::take(&mut st.progress);
                        let exhausted = st.ordinal >= slots;
                        let pairs_count = raw_pairs.len();
                        progress.pairs = pairs_count;

                        if raw_pairs.is_empty() {
                            drop(pair_holds);
                            if exhausted {
                                levels.pop();
                            }
                            if progress.run_reads > 0
                                || progress.right_slots > 0
                                || progress.run_replayed > 0
                                || !progress.window_receipts.is_empty()
                            {
                                return Ok(Some(TraversalAction::Progress(progress)));
                            }
                            return Ok(None);
                        }

                        let mut next_admission = self.account.scoped_admission();
                        let child_tuples =
                            level.tuples.extend(step.step + 1, raw_pairs, &mut next_admission)?;
                        drop(pair_holds);
                        let child_tuples = child_tuples
                            .retain_checked(entry(self.stages, depth + 1)?, &mut next_admission)?;
                        if exhausted {
                            levels.pop();
                        }
                        if !child_tuples.rows().is_empty() {
                            let child = Level::open(
                                depth + 1,
                                child_tuples,
                                next_admission,
                                entry(&self.steps, depth + 1)?,
                                depth + 2 == self.steps.len(),
                                &self.account,
                            )?;
                            levels.push(child);
                        }
                        return Ok(Some(TraversalAction::Progress(progress)));
                    }

                    // Branch 2a: resuming an anchored single-key run mid-ordinal.
                    if st.run.is_some() || st.run_skip > 0 {
                        let probe = entry(&level.keys, st.ordinal)?
                            .as_ref()
                            .ok_or_else(|| invalid("Intermediate run resume missing join key"))?
                            .clone();
                        st.slice_started = true;
                        let partial_or_null =
                            !table.full_indexed || probe_has_null_prefix(&probe, table.indexed_len);
                        let (want, adaptive) = if st.run_skip > 0 {
                            (
                                if partial_or_null {
                                    SIDE_LIMIT
                                } else {
                                    st.run_skip.min(SIDE_LIMIT)
                                },
                                false,
                            )
                        } else if has_on {
                            (SIDE_LIMIT, true)
                        } else {
                            let w = match step.mode {
                                Mode::Inner | Mode::Left => {
                                    (SIDE_LIMIT - st.pairs.len()).min(SIDE_LIMIT)
                                },
                                Mode::Semi | Mode::Anti => {
                                    if partial_or_null { SIDE_LIMIT } else { 1 }
                                },
                            };
                            (w, w > 1)
                        };
                        let page_anchor = st.run.clone();
                        let continuation = st.run.take();
                        *awaiting = Awaiting::IntermediateRun { page_anchor };
                        return Ok(Some(TraversalAction::ReadRun {
                            step: step.step,
                            probe,
                            want,
                            adaptive,
                            continuation,
                        }));
                    }

                    // Branch 2b: fresh slice opens an initial batch over remaining non-null keys.
                    if !st.slice_started {
                        st.slice_started = true;
                        let probes = distinct_probes(&level.keys, st.ordinal, |_| true)?;
                        if !probes.is_empty() {
                            *awaiting = Awaiting::IntermediateBatch {
                                slot: 0,
                                probes: probes.clone(),
                            };
                            return Ok(Some(TraversalAction::ReadBatch {
                                step: step.step,
                                probes,
                                existence: existence && !has_on,
                                max_rows: SIDE_LIMIT,
                            }));
                        }
                        st.frontier = IntermediateFrontier::Done;
                    }

                    // Branch 2c: null left key emits unmatched Left/Anti directly.
                    let Some(probe_key) = entry(&level.keys, st.ordinal)?.as_ref() else {
                        if emissions(step.mode, 0) == 1 {
                            st.pairs.push((st.ordinal, None));
                            st.progress.run_pairs += 1;
                        }
                        st.ordinal += 1;
                        st.emitted = 0;
                        st.run = None;
                        st.run_skip = 0;
                        st.matched_any = false;
                        continue;
                    };

                    // Branch 2d: if probe is unsettled and within frontier, consult ProbeAccess.
                    if st.emitted == 0
                        && st.frontier.admits(probe_key)
                        && !st.windows.iter().flatten().any(|w| w.settles(probe_key))
                    {
                        let unsettled_probes =
                            distinct_probes(&level.keys, st.ordinal, |k| st.frontier.admits(k))?;
                        st.plan.unsettled = unsettled_probes.len();
                        st.plan.room = SIDE_LIMIT - st.pairs.len();
                        let probe_choice = plan_probe_access(
                            st.plan,
                            &table.disclosure,
                            table.allow_cost_alternatives,
                        );
                        if probe_choice.plan == ProbeAccess::Batch && !unsettled_probes.is_empty() {
                            st.windows[1] = None;
                            *awaiting = Awaiting::IntermediateBatch {
                                slot: 1,
                                probes: unsettled_probes.clone(),
                            };
                            return Ok(Some(TraversalAction::ReadBatch {
                                step: step.step,
                                probes: unsettled_probes,
                                existence: existence && !has_on,
                                max_rows: SIDE_LIMIT,
                            }));
                        }
                    }

                    // Branch 2e: key is settled in an open batch window.
                    if let Some(batch_idx) = st
                        .windows
                        .iter()
                        .position(|w| w.as_ref().is_some_and(|w| w.settles(probe_key)))
                    {
                        let account = &self.account;
                        let IntermediateTableState {
                            ordinal,
                            emitted,
                            run,
                            run_skip,
                            matched_any,
                            windows,
                            pairs,
                            pair_holds,
                            progress,
                            ..
                        } = st;
                        let batch = entry(windows, batch_idx)?
                            .as_ref()
                            .ok_or_else(|| invalid("Missing join window"))?;
                        let end = level
                            .keys
                            .iter()
                            .enumerate()
                            .skip(*ordinal)
                            .find(|(_, key)| key.as_ref().is_some_and(|k| !batch.settles(k)))
                            .map_or(slots, |(slot, _)| slot);
                        let left_keys =
                            level.keys.get(..end).ok_or_else(|| invalid("Missing join window"))?;

                        if let Some(On { pred: on_pred, can_fail }) = step.on_predicate.as_ref() {
                            let mut scratch_admission = account.scoped_admission();
                            let left_rows = level.tuples.rows();
                            let receipt = with_scratch(
                                &mut scratch_admission,
                                run_workspace(batch.keys.len()),
                                |_| {
                                    let index = JoinMatches::new(
                                        left_keys,
                                        &batch.keys,
                                        JOIN_SCRATCH_BYTES,
                                    );
                                    let mut enumerated = 0usize;
                                    let mut ord = *ordinal;
                                    while ord < end && pairs.len() < SIDE_LIMIT {
                                        let key_run = index.run(ord);
                                        let mut matched_here = false;
                                        let mut emitted_here = 0usize;
                                        let mut split_raw: Option<usize> = None;
                                        for nth in 0..key_run.len() {
                                            let Some(r_slot) = key_run.get(nth) else { break };
                                            enumerated += 1;
                                            let row = entry(&batch.rows, r_slot)?;
                                            if eval_on_pair(on_pred, entry(left_rows, ord)?, row)? {
                                                let first = !matched_here;
                                                matched_here = true;
                                                match step.mode {
                                                    Mode::Inner | Mode::Left => {
                                                        let row_hold = account
                                                            .hold(checked_fields_bytes(row)?)?;
                                                        pair_holds.absorb(row_hold);
                                                        pairs.push((ord, Some(row.clone())));
                                                        emitted_here += 1;
                                                        if pairs.len() == SIDE_LIMIT {
                                                            if nth + 1 < key_run.len() {
                                                                split_raw = Some(nth + 1);
                                                            }
                                                            break;
                                                        }
                                                    },
                                                    Mode::Semi if first => pairs.push((ord, None)),
                                                    Mode::Semi | Mode::Anti => {},
                                                }
                                            }
                                            if !reads_on(step.mode, matched_here, *can_fail) { break; }
                                        }
                                        if let Some(raw_skip) = split_raw {
                                            *ordinal = ord;
                                            *emitted = emitted_here;
                                            *run = None;
                                            *run_skip = raw_skip;
                                            *matched_any = true;
                                            break;
                                        }
                                        if !matched_here
                                            && left_alone(step.mode, false)
                                        {
                                            enumerated += 1;
                                            pairs.push((ord, None));
                                        }
                                        ord += 1;
                                        *ordinal = ord;
                                        *emitted = 0;
                                        *run = None;
                                        *run_skip = 0;
                                        *matched_any = false;
                                    }
                                    Ok(Receipt {
                                        strategy: index.strategy(),
                                        workspace_bytes: index.workspace_bytes(),
                                        enumerated,
                                        replayed: 0,
                                    })
                                },
                            )?;
                            drop(scratch_admission);
                            progress.window_receipts.push(receipt);
                        } else {
                            let from = Resume { left: *ordinal, emitted: *emitted };
                            let page = equijoin::page(
                                step.mode,
                                left_keys,
                                &batch.keys,
                                from,
                                SIDE_LIMIT - pairs.len(),
                                JOIN_SCRATCH_BYTES,
                            )?;
                            progress.window_receipts.push(page.receipt);
                            for pair in page.pairs {
                                match pair.right {
                                    Some(r_slot) => {
                                        let row = entry(&batch.rows, r_slot)?;
                                        let row_hold =
                                            account.hold(checked_fields_bytes(row)?)?;
                                        pair_holds.absorb(row_hold);
                                        pairs.push((pair.left, Some(row.clone())));
                                    },
                                    None => {
                                        pairs.push((pair.left, None));
                                    },
                                }
                            }
                            match page.resume {
                                Some(Resume { left: next_ord, emitted: next_emitted }) => {
                                    *ordinal = next_ord;
                                    *emitted = next_emitted;
                                    *run = None;
                                    *run_skip = next_emitted;
                                    *matched_any = next_emitted > 0;
                                },
                                None => {
                                    *ordinal = end;
                                    *emitted = 0;
                                    *run = None;
                                    *run_skip = 0;
                                    *matched_any = false;
                                },
                            }
                        }
                        continue;
                    }

                    // Branch 2f: start a fresh single-key run for this unsettled key.
                    let probe = probe_key.clone();
                    let partial_or_null =
                        !table.full_indexed || probe_has_null_prefix(&probe, table.indexed_len);
                    let (want, adaptive) = if has_on {
                        (SIDE_LIMIT, true)
                    } else {
                        let w = match step.mode {
                            Mode::Inner | Mode::Left => {
                                (SIDE_LIMIT - st.pairs.len()).min(SIDE_LIMIT)
                            },
                            Mode::Semi | Mode::Anti => {
                                if partial_or_null { SIDE_LIMIT } else { 1 }
                            },
                        };
                        (w, w > 1)
                    };
                    *awaiting = Awaiting::IntermediateRun { page_anchor: None };
                    return Ok(Some(TraversalAction::ReadRun {
                        step: step.step,
                        probe,
                        want,
                        adaptive,
                        continuation: None,
                    }));
                }
            },

            LevelState::TerminalMaterialized {
                next_ordinal,
                run_offset,
                matched,
                reported_right_slots,
            } => {
                let StepPartner::Materialized(mat) = step.partner else {
                    return Err(invalid("TerminalMaterialized paired with non-materialized partner"));
                };
                if *next_ordinal >= slots {
                    levels.pop();
                    return Ok(None);
                }
                let existence = !shows_right(step.mode);
                let can_fail = step.on_predicate.as_ref().is_some_and(|on| on.can_fail);
                let mut pairs_this_step = 0usize;

                while *next_ordinal < slots && pairs_this_step < SIDE_LIMIT {
                    let left_row = entry(level.tuples.rows(), *next_ordinal)?;
                    let slice: &[JoinedRow] = if mat.is_unkeyed() {
                        mat.rows()
                    } else {
                        match entry(&level.keys, *next_ordinal)? {
                            Some(key) => mat.run_for(key),
                            None => &[],
                        }
                    };
                    let end = (*run_offset).saturating_add(SIDE_LIMIT).min(slice.len());
                    let chunk = slice
                        .get(*run_offset..end)
                        .ok_or_else(|| invalid("Stale join position"))?;
                    let ended = end == slice.len();

                    let fold = if step.on_predicate.is_some() {
                        let mut matched_arr = [*matched];
                        let fold = fold_terminal_run_matched(
                            step.mode,
                            step.on_predicate.as_ref(),
                            self.final_stage.as_ref(),
                            &[left_row],
                            chunk,
                            &mut matched_arr,
                            ended,
                            consumer,
                            consumer_budget,
                        )?;
                        *matched = matched_arr[0];
                        fold
                    } else {
                        let done = ended || (existence && !chunk.is_empty());
                        let fold = fold_terminal_run(
                            step.mode,
                            self.final_stage.as_ref(),
                            &[left_row],
                            chunk,
                            *run_offset,
                            done,
                            consumer,
                            consumer_budget,
                        )?;
                        if existence && !chunk.is_empty() {
                            *matched = true;
                        }
                        fold
                    };

                    let Fold::Folded(pairs) = fold else {
                        self.state = TraversalState::OverBound;
                        return Ok(Some(TraversalAction::OverBound));
                    };
                    pairs_this_step += pairs;
                    *run_offset = end;
                    if ended || !reads_on(step.mode, *matched, can_fail) {
                        *next_ordinal += 1;
                        *run_offset = 0;
                        *matched = false;
                    }
                }

                let right_slots = if !*reported_right_slots {
                    *reported_right_slots = true;
                    mat.len()
                } else {
                    0
                };
                if *next_ordinal >= slots {
                    levels.pop();
                    if levels.is_empty() {
                        self.state = TraversalState::Done;
                    }
                }
                Ok(Some(TraversalAction::Progress(StepProgress {
                    pairs: pairs_this_step,
                    run_pairs: pairs_this_step,
                    right_slots,
                    ..StepProgress::default()
                })))
            },

            LevelState::TerminalTable(st) => {
                let StepPartner::Table(table) = step.partner else {
                    return Err(invalid("TerminalTable paired with non-table partner"));
                };
                let existence = !shows_right(step.mode);
                let has_on = step.on_predicate.is_some();

                loop {
                    if let Some(active) = st.active_run.as_mut() {
                        let want = if existence
                            && !has_on
                            && table.full_indexed
                            && !probe_has_null_prefix(&active.probe, table.indexed_len)
                        {
                            1
                        } else {
                            SIDE_LIMIT
                        };
                        let probe = active.probe.clone();
                        let continuation = active.continuation.take();
                        *awaiting = Awaiting::TerminalRun;
                        return Ok(Some(TraversalAction::ReadRun {
                            step: step.step,
                            probe,
                            want,
                            adaptive: want > 1,
                            continuation,
                        }));
                    }

                    let first = level
                        .keys
                        .iter()
                        .flatten()
                        .filter(|k| st.pending.admits(Some(*k)))
                        .min()
                        .cloned();
                    if st.pending != TerminalPending::All && first.is_none() {
                        levels.pop();
                        return Ok(None);
                    }

                    match st.access {
                        ProbeAccess::Batch => {
                            let probes =
                                distinct_probes(&level.keys, 0, |k| st.pending.admits(Some(k)))?;
                            if probes.is_empty() {
                                // Every slot in this terminal level has a None key; fold without any Store read.
                                let window_keys: Vec<Option<&JoinKey>> =
                                    level.keys.iter().map(Option::as_ref).collect();
                                let window_rows: Vec<&JoinedRow> =
                                    level.tuples.rows().iter().collect();
                                let empty_keys: [Option<&JoinKey>; 0] = [];
                                let fold = fold_terminal_window(
                                    step.mode,
                                    step.on_predicate.as_ref(),
                                    self.final_stage.as_ref(),
                                    (&window_keys, &window_rows),
                                    (&empty_keys, &[]),
                                    JOIN_SCRATCH_BYTES,
                                    consumer,
                                    consumer_budget,
                                )?;
                                let Fold::Folded(receipt) = fold else {
                                    self.state = TraversalState::OverBound;
                                    return Ok(Some(TraversalAction::OverBound));
                                };
                                levels.pop();
                                if levels.is_empty() {
                                    self.state = TraversalState::Done;
                                }
                                return Ok(Some(TraversalAction::Progress(StepProgress {
                                    pairs: receipt.enumerated,
                                    window_receipts: vec![receipt],
                                    ..StepProgress::default()
                                })));
                            }
                            *awaiting = Awaiting::TerminalBatch { probes: probes.clone() };
                            return Ok(Some(TraversalAction::ReadBatch {
                                step: step.step,
                                probes,
                                existence: existence && !has_on,
                                max_rows: SIDE_LIMIT,
                            }));
                        },
                        ProbeAccess::Run => {
                            let probe = first
                                .ok_or_else(|| invalid("Terminal run missing probe key"))?;
                            let hot_slots: Vec<usize> = level
                                .keys
                                .iter()
                                .enumerate()
                                .filter(|(_, key)| key.as_ref() == Some(&probe))
                                .map(|(slot, _)| slot)
                                .collect();
                            let matched = if has_on {
                                vec![false; hot_slots.len()]
                            } else {
                                Vec::new()
                            };
                            st.active_run = Some(ActiveTerminalRun {
                                probe,
                                hot_slots,
                                before: 0,
                                matched,
                                continuation: None,
                            });
                        },
                    }
                }
            },
        }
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
    for key in keys {
        let Some(key) = key else {
            return Err(invalid("Batch reply contains a null key"));
        };
        if probes.binary_search_by(|probe| probe.borrow().cmp(key)).is_err() {
            return Err(invalid("Batch reply key was not requested"));
        }
        if below.is_some_and(|bound| key >= bound) {
            return Err(invalid("Batch reply key is not strictly below its settled bound"));
        }
    }
    Ok(())
}

/// Evaluate `final_stage` on one surviving terminal pair and forward passing pairs
/// to `consumer`. Caller has already counted this pair as folded work.
fn emit_terminal_pair(
    final_stage: Option<&TuplePredicate<Column>>,
    left: &JoinedRow,
    right: Option<&JoinedRow>,
    consumer: &mut impl JoinConsumer,
    budget: &mut impl Admission,
) -> Result<Fold<()>> {
    if let Some(predicate) = final_stage {
        let read = |column: &Column| column.of(left, right);
        if !predicate.holds_checked(&read).map_err(ScalarError::into_anomaly)? {
            return Ok(Fold::Folded(()));
        }
    }
    consumer.accept(left, right, budget)
}

#[allow(clippy::too_many_arguments)]
fn fold_terminal_window<K: Ord>(
    mode: Mode,
    on: Option<&On>,
    final_stage: Option<&TuplePredicate<Column>>,
    left: (&[Option<K>], &[&JoinedRow]),
    right: (&[Option<K>], &[JoinedRow]),
    scratch_bytes: usize,
    consumer: &mut impl JoinConsumer,
    budget: &mut impl Admission,
) -> Result<Fold<Receipt>> {
    let ((left_keys, left_rows), (right_keys, right_rows)) = (left, right);
    if left_keys.len() > SIDE_LIMIT
        || right_keys.len() > SIDE_LIMIT
        || left_keys.len() != left_rows.len()
        || right_keys.len() != right_rows.len()
    {
        return Err(invalid("Invalid terminal equality join window"));
    }
    with_scratch(budget, run_workspace(right_keys.len()), |budget| {
        let index = JoinMatches::new(left_keys, right_keys, scratch_bytes);
        let mut enumerated = 0usize;
        if let Some(On { pred: on_pred, can_fail }) = on {
            for (ordinal, &left_row) in left_rows.iter().enumerate() {
                let run = index.run(ordinal);
                let mut matched_any = false;
                for nth in 0..run.len() {
                    let Some(right_ord) = run.get(nth) else { break };
                    enumerated += 1;
                    let right_row = entry(right_rows, right_ord)?;
                    if eval_on_pair(on_pred, left_row, right_row)? {
                        let first = !matched_any;
                        matched_any = true;
                        match mode {
                            Mode::Inner | Mode::Left => {
                                if matches!(
                                    emit_terminal_pair(
                                        final_stage,
                                        left_row,
                                        Some(right_row),
                                        consumer,
                                        budget,
                                    )?,
                                    Fold::OverBound
                                ) {
                                    return Ok(Fold::OverBound);
                                }
                            },
                            Mode::Semi if first => {
                                if matches!(
                                    emit_terminal_pair(
                                        final_stage,
                                        left_row,
                                        None,
                                        consumer,
                                        budget,
                                    )?,
                                    Fold::OverBound
                                ) {
                                    return Ok(Fold::OverBound);
                                }
                            },
                            Mode::Semi | Mode::Anti => {},
                        }
                    }
                    if !reads_on(mode, matched_any, *can_fail) { break; }
                }
                if !matched_any && left_alone(mode, false) {
                    enumerated += 1;
                    if matches!(
                        emit_terminal_pair(
                            final_stage,
                            left_row,
                            None,
                            consumer,
                            budget,
                        )?,
                        Fold::OverBound
                    ) {
                        return Ok(Fold::OverBound);
                    }
                }
            }
        } else {
            for (ordinal, &left_row) in left_rows.iter().enumerate() {
                let run = index.run(ordinal);
                let count = emissions(mode, run.len());
                for nth in 0..count {
                    enumerated += 1;
                    let partner = match mode {
                        Mode::Inner | Mode::Left => run
                            .get(nth)
                            .map(|slot| entry(right_rows, slot))
                            .transpose()?,
                        Mode::Semi | Mode::Anti => None,
                    };
                    if matches!(
                        emit_terminal_pair(
                            final_stage,
                            left_row,
                            partner,
                            consumer,
                            budget,
                        )?,
                        Fold::OverBound
                    ) {
                        return Ok(Fold::OverBound);
                    }
                }
            }
        }
        Ok(Fold::Folded(Receipt {
            strategy: index.strategy(),
            workspace_bytes: index.workspace_bytes(),
            enumerated,
            replayed: 0,
        }))
    })
}

#[allow(clippy::too_many_arguments)]
fn fold_terminal_run(
    mode: Mode,
    final_stage: Option<&TuplePredicate<Column>>,
    left: &[&JoinedRow],
    partners: &[JoinedRow],
    before: usize,
    ended: bool,
    consumer: &mut impl JoinConsumer,
    budget: &mut impl Admission,
) -> Result<Fold<usize>> {
    if left.len() > SIDE_LIMIT || partners.len() > SIDE_LIMIT {
        return Err(invalid("Invalid terminal equality join run"));
    }
    let alone = alone_on_page(mode, before, partners.len(), ended);
    let matched = if shows_right(mode) { partners } else { &[] };
    let mut folded = 0usize;
    for &row in left {
        for partner in alone.then_some(None).into_iter().chain(matched.iter().map(Some)) {
            folded += 1;
            if matches!(
                emit_terminal_pair(final_stage, row, partner, consumer, budget)?,
                Fold::OverBound
            ) {
                return Ok(Fold::OverBound);
            }
        }
    }
    Ok(Fold::Folded(folded))
}

#[allow(clippy::too_many_arguments)]
fn fold_terminal_run_matched(
    mode: Mode,
    on: Option<&On>,
    final_stage: Option<&TuplePredicate<Column>>,
    left: &[&JoinedRow],
    partners: &[JoinedRow],
    matched: &mut [bool],
    ended: bool,
    consumer: &mut impl JoinConsumer,
    budget: &mut impl Admission,
) -> Result<Fold<usize>> {
    if left.len() > SIDE_LIMIT || partners.len() > SIDE_LIMIT || matched.len() != left.len() {
        return Err(invalid("Invalid terminal filtered equality join run"));
    }
    let mut folded = 0usize;
    let can_fail = on.is_some_and(|on| on.can_fail);
    for (&row, matched) in left.iter().zip(matched) {
        if reads_on(mode, *matched, can_fail) {
            for partner in partners {
                folded += 1;
                let ok = match on {
                    Some(on) => eval_on_pair(&on.pred, row, partner)?,
                    None => true,
                };
                if ok {
                    let first = !*matched;
                    *matched = true;
                    match mode {
                        Mode::Inner | Mode::Left => {
                            if matches!(
                                emit_terminal_pair(
                                    final_stage,
                                    row,
                                    Some(partner),
                                    consumer,
                                    budget,
                                )?,
                                Fold::OverBound
                            ) {
                                return Ok(Fold::OverBound);
                            }
                        },
                        Mode::Semi if first => {
                            if matches!(
                                emit_terminal_pair(final_stage, row, None, consumer, budget)?,
                                Fold::OverBound
                            ) {
                                return Ok(Fold::OverBound);
                            }
                        },
                        Mode::Semi | Mode::Anti => {},
                    }
                }
                if !reads_on(mode, *matched, can_fail) { break; }
            }
        }
        if ended && !*matched && left_alone(mode, false) {
            folded += 1;
            if matches!(
                emit_terminal_pair(final_stage, row, None, consumer, budget)?,
                Fold::OverBound
            ) {
                return Ok(Fold::OverBound);
            }
        }
    }
    Ok(Fold::Folded(folded))
}

#[cfg(test)]
mod tests {
    use super::{
        BatchReply, JoinConsumer, JoinTraversal, RunReply, StepPartner, StepProgress, TablePartner,
        TraversalAction, TraversalPlan, TraversalStepSpec, WindowConsumer,
    };
    use crate::{
        algebra::Disclosure,
        errors::SCALAR_OVERFLOW,
        filter::Compare,
        model::Value,
        query::{
            Group,
            equijoin::{
                Column, ComputedMeasure, Fold, JoinKey, JoinReduction, JoinedRow, KeyEquality,
                MaterializedRight, Mode, SIDE_LIMIT, Side,
            },
            join_chain::{MAX_RELATIONSHIPS, TupleColumn, column},
            tuple_expr::{ScalarExpr, ScalarOp},
            tuple_predicate::{Operand, TuplePredicate},
            window::{PartitionWindow, WindowOp, WindowOrder, WindowSpec, WindowedRows},
        },
        workspace::{Account, fields_bytes},
    };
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
            disclosure: Disclosure::PUBLIC,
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
        consumer_budget: &mut impl crate::read::Admission,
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
