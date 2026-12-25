//! Passive native multiway delta join, staged tuple-predicate filtering,
//! computed dimensions/measures, composable nested intermediates, and grouped
//! aggregation over admitted full-image streams.
//!
//! Each relationship `s` in `0..steps.len()` joins the composed tuple stream of
//! earlier relations `0..=s` with relation `s + 1` via a bidirectional
//! [`DeltaJoin`] keyed by componentwise [`JoinKey`] (`1..=MAX_JOIN_KEYS`).
//! Both sides stay indexed by join key, so:
//! * reverse lookups from any child relation propagate upward in `O(log n)`
//!   without rescanning untouched relations;
//! * new keys on either side match immediately against the opposite index
//!   without reseeding;
//! * `Left`, `Semi`, and `Anti` transitions fire only when a key's partner set
//!   crosses empty/non-empty (`0 -> 1` or `1 -> 0`), keeping `2 -> 1` silent
//!   for `Semi` and `Anti` joins;
//! * simultaneous multi-side changes within one commit consolidate per side
//!   and apply left before right so the bilinear cross term `ΔL ⋈ ΔR` fires
//!   exactly once;
//! * [`MaintainedTree`] composes nested `Query` (with optional `counted`
//!   multiplicity expansion and constant `extend` fields) and `UnionAll`
//!   intermediates bottom-up across bounded depth (`<= 4`) and branch caps
//!   (`2..=8`) in one atomic commit step.
//!
//! Output groups are maintained in [`Groups`] and paged through RTDB's exact
//! [`order_groups`] so incremental output matches fresh snapshot folding at
//! every cut. Any error poisons the operator so half-applied state is never
//! served.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    count_contributors::shown_columns,
    model::{ColumnType, MAX_DECIMAL_PRECISION, Value},
    query::{
        Group,
        equijoin::{JoinKey, JoinedRow, KeyEquality, KeyWithoutOrder, MAX_JOIN_KEYS, Mode, row_key},
        group_page::{GroupOrder, GroupPage, order_groups},
        join_chain::{MAX_RELATIONSHIPS, StageStep, TupleColumn, stages_for_steps},
        tuple_expr::{GroupKey, Kind, ScalarError, ScalarExpr, WrittenValue, group_key, in_key_order, whole_key},
        tuple_predicate::TuplePredicate,
    },
    workspace::fields_bytes,
};

use super::counts::{HeldRows, RowsMoved};
use super::shown::Shown;
use super::{BatchAnswer, Cell, DeltaJoin, Groups, Join, Reduction, Refusal, checked_add_u64, consolidate_entry};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relational_step;

static NULL: Value = Value::Null;

/// Maximum nesting depth of maintained intermediate relations (`base_input` / `right_input`).
pub const MAX_MAINTAINED_INTERMEDIATE_DEPTH: usize = 4;

/// Maximum branches in one maintained `UnionAll` intermediate.
pub const MAX_MAINTAINED_UNION_BRANCHES: usize = 8;

/// Default maximum distinct non-null entries retained across all `CountDistinct`
/// accumulators of one maintained relation view before refusing [`Refusal::DistinctBound`].
pub const MAX_MAINTAINED_DISTINCT_VALUES: usize = 65_536;

/// Whether join keys use standard SQL null non-matching or null-safe equality.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinKeyMode {
    /// Any null or absent key component matches nothing.
    #[default]
    Standard,
    /// Null matches null across present rows (`IS NOT DISTINCT FROM`).
    /// When `JoinStepSpec::require_present` names an unmatched outer-joined
    /// relation slot, that tuple still produces `None` and never matches.
    NullSafe,
}

impl From<JoinKeyMode> for KeyEquality {
    fn from(mode: JoinKeyMode) -> Self {
        match mode {
            JoinKeyMode::Standard => Self::Standard,
            JoinKeyMode::NullSafe => Self::Exact,
        }
    }
}

/// One equality key pair connecting a left scalar expression over earlier
/// relations (`0..=step_idx`) to a right scalar expression over the newly
/// joined relation (`step_idx + 1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyPair {
    /// Expression evaluated over earlier relations (`0` is base; `n` is introduced by step `n - 1`).
    pub left: ScalarExpr<TupleColumn>,
    /// Expression evaluated over the newly joined right relation (`step_idx + 1`).
    pub right: ScalarExpr<String>,
}

impl JoinKeyPair {
    /// Shorthand for a plain column equality pair `left_relation.left_field = right.right_field`.
    pub fn column(
        left_relation: usize,
        left_field: impl Into<String>,
        right_field: impl Into<String>,
    ) -> Self {
        Self {
            left: ScalarExpr::Column(TupleColumn {
                relation: left_relation,
                field: left_field.into(),
            }),
            right: ScalarExpr::Column(right_field.into()),
        }
    }

    /// General equality key pair `left_expr = right_expr`.
    pub fn expr(left: ScalarExpr<TupleColumn>, right: ScalarExpr<String>) -> Self {
        Self { left, right }
    }

    /// Plain right column name when `right` is a direct column reference.
    pub fn right_column(&self) -> Option<&str> {
        match &self.right {
            ScalarExpr::Column(field) => Some(field.as_str()),
            _ => None,
        }
    }
}

/// One relationship step in a maintained join tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinStepSpec {
    pub mode: Mode,
    pub keys: Vec<JoinKeyPair>,
    pub key_mode: JoinKeyMode,
    /// Optional earlier relation ordinal that MUST be present (matched, not
    /// outer-padded `None`) for this step to probe a key. Required when
    /// flattening `a LEFT JOIN (b LEFT JOIN_exact c)` so an absent `b`
    /// produces `None` instead of fabricating a null-safe match.
    pub require_present: Option<usize>,
    /// Optional cross-side match predicate tested on `(left_tuple, candidate_right)`
    /// BEFORE deciding `Inner`/`Left`/`Semi`/`Anti` matching. May reference the
    /// candidate right relation (`step_idx + 1`) even for `Semi` and `Anti` joins.
    pub on_predicate: Option<TuplePredicate<TupleColumn>>,
    /// Bounded non-equi join (`keys` must be empty). Every present left tuple
    /// probes every right row under `on_predicate` (or cross product if `None`).
    pub non_equi: bool,
}

impl JoinStepSpec {
    /// The key of a row on the side that `eval` reads, by the rule of a fresh read ([`row_key`]). All rows of a join without
    /// an equality have one key.
    fn key_of_row(&self, eval: impl Fn(&JoinKeyPair) -> Result<Value, ScalarError>) -> Result<Option<JoinKey>, Refusal> {
        let parts = if self.non_equi { vec![Ok(Value::Bool(true))] } else { self.keys.iter().map(eval).collect() };
        row_key(parts, self.key_mode.into()).map_err(scalar_error_to_refusal)
    }
}

/// One grouped measure maintained over the joined tuple stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationMeasure {
    Count,
    CountField(ScalarExpr<TupleColumn>),
    /// Distinct non-null value count by [`crate::query::tuple_expr::distinct_bytes`] (cross-scale decimal equality,
    /// one NaN, two zeros), bounded by
    /// `RelationSpec::distinct_limit` and `RelationSpec::max_bytes`.
    CountDistinct(ScalarExpr<TupleColumn>),
    /// Exact sum over Int64, Float64, or exact widening Decimal expressions.
    Sum(ScalarExpr<TupleColumn>),
    /// Exact floating-point sum (`Float64` or `Null`).
    FloatSum(ScalarExpr<TupleColumn>),
    /// Exact decimal sum at uniform `scale` (`Decimal` at `scale` or `Null`).
    DecimalSum { expr: ScalarExpr<TupleColumn>, scale: u8 },
    Average(ScalarExpr<TupleColumn>),
    Min(ScalarExpr<TupleColumn>),
    Max(ScalarExpr<TupleColumn>),
}

impl RelationMeasure {
    fn reduction(&self) -> Reduction {
        match self {
            Self::Count | Self::CountField(_) => Reduction::Count,
            Self::CountDistinct(_) => Reduction::CountDistinct,
            Self::Sum(_) | Self::FloatSum(_) => Reduction::Sum,
            Self::DecimalSum { scale, .. } => Reduction::DecimalSum(*scale),
            Self::Average(_) => Reduction::Average,
            Self::Min(_) => Reduction::Min,
            Self::Max(_) => Reduction::Max,
        }
    }

    fn expr(&self) -> Option<&ScalarExpr<TupleColumn>> {
        match self {
            Self::Count => None,
            Self::CountField(expr)
            | Self::CountDistinct(expr)
            | Self::Sum(expr)
            | Self::FloatSum(expr)
            | Self::DecimalSum { expr, .. }
            | Self::Average(expr)
            | Self::Min(expr)
            | Self::Max(expr) => Some(expr),
        }
    }
}

/// Declarative specification of a natively maintained grouped relation over
/// `0..=MAX_RELATIONSHIPS` equality or bounded non-equi joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationSpec {
    /// Join steps `0..steps.len()`, introducing relations `1..=steps.len()`.
    pub steps: Vec<JoinStepSpec>,
    /// Post-join predicate tested over composed tuples (staged per join step).
    pub matching: TuplePredicate<TupleColumn>,
    /// Output group dimensions (`0..=64`), plain column or computed [`ScalarExpr`].
    pub group_by: Vec<ScalarExpr<TupleColumn>>,
    /// Output group measures (`1..=16`).
    pub measures: Vec<RelationMeasure>,
    /// Emit one zero/null group when `group_by` is empty and no tuple matches.
    pub empty_global: bool,
    /// Maximum number of live groups admitted (`>= 1`).
    pub group_limit: usize,
    /// Maximum distinct value entries admitted across all `CountDistinct`
    /// accumulators of this view (`>= 1`).
    pub distinct_limit: usize,
    /// Maximum retained and transient fanout bytes admitted.
    pub max_bytes: u64,
}

/// Consolidated per-relation (or per-leaf-source) Z-set deltas for one cut or commit batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelationBatch {
    relations: BTreeMap<usize, BTreeMap<Shown<JoinedRow>, i64>>,
}

impl RelationBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.relations.is_empty()
    }

    /// Add `weight` (`+1` insert, `-1` retract) for `row` in `relation`,
    /// pruning net-zero entries.
    pub fn change(&mut self, relation: usize, row: JoinedRow, weight: i64) -> Result<(), Refusal> {
        if weight == 0 {
            return Ok(());
        }
        self.take(relation, shown_row(row)?, weight)
    }

    fn take(&mut self, relation: usize, row: Shown<JoinedRow>, weight: i64) -> Result<(), Refusal> {
        if weight == 0 {
            return Ok(());
        }
        let bag = self.relations.entry(relation).or_default();
        consolidate_entry(bag, row, weight)?;
        if bag.is_empty() {
            self.relations.remove(&relation);
        }
        Ok(())
    }

    /// Record an insert or in-place replacement (retracting each `before` image
    /// and inserting `after`).
    pub fn put(
        &mut self,
        relation: usize,
        before: impl IntoIterator<Item = JoinedRow>,
        after: JoinedRow,
    ) -> Result<(), Refusal> {
        for prior in before {
            self.change(relation, prior, -1)?;
        }
        self.change(relation, after, 1)
    }

    /// Record deletion of one or more prior images.
    pub fn delete(
        &mut self,
        relation: usize,
        before: impl IntoIterator<Item = JoinedRow>,
    ) -> Result<(), Refusal> {
        for prior in before {
            self.change(relation, prior, -1)?;
        }
        Ok(())
    }
}

fn scalar_error_to_refusal(error: ScalarError) -> Refusal {
    match error {
        ScalarError::OutOfRange(_) => Refusal::Overflow,
        ScalarError::TypeInexact(_) => Refusal::ScalarInexact,
        ScalarError::Invalid(_) => Refusal::InvalidPlan,
        ScalarError::ByZero(_) => Refusal::ByZero,
    }
}

/// A row under the bytes of its columns. They tell apart what the order of [`Value`] does: every NaN is one, the two zeros are
/// two, and a decimal is its scale and its digits.
fn shown_row(row: JoinedRow) -> Result<Shown<JoinedRow>, Refusal> {
    let bytes = shown_columns(&row).ok_or(Refusal::Overflow)?;
    Ok(Shown::new(row, bytes))
}

/// Composed tuple across relations `0..=stage`. An unmatched partner of an
/// outer join (or a non-emitting semi/anti join) is `None`, keeping unmatched
/// partner absence distinct from a present row carrying an explicit `Value::Null`.
///
/// Its bytes are those of its relations one after another: [`ABSENT`], or [`PRESENT`] and the bytes of the row.
type ComposedTuple = Shown<Vec<Option<JoinedRow>>>;

const ABSENT: u8 = 0;
const PRESENT: u8 = 1;

impl Shown<Vec<Option<JoinedRow>>> {
    fn base(row: Shown<JoinedRow>) -> Self {
        let (row, mut bytes) = row.into_parts();
        bytes.insert(0, PRESENT);
        Self::new(vec![Some(row)], bytes)
    }

    /// This tuple and then `right`, or an absent partner where there is none or the join does not show it.
    fn extend(&self, right: Option<&Self>, emits_right: bool) -> Self {
        let right = right.filter(|_| emits_right);
        let mut relations = Vec::with_capacity(self.held().len() + 1);
        relations.extend(self.held().iter().cloned());
        let mut bytes = Vec::with_capacity(self.bytes().len() + right.map_or(1, |right| right.bytes().len()));
        bytes.extend_from_slice(self.bytes());
        match right {
            Some(right) => {
                relations.extend(right.held().iter().cloned());
                bytes.extend_from_slice(right.bytes());
            }
            None => {
                relations.push(None);
                bytes.push(ABSENT);
            }
        }
        Self::new(relations, bytes)
    }

    fn value(&self, col: &TupleColumn) -> &Value {
        self.held()
            .get(col.relation)
            .and_then(Option::as_ref)
            .and_then(|row| row.get(&col.field))
            .unwrap_or(&NULL)
    }

    fn left_key(&self, step: &JoinStepSpec) -> Result<Option<JoinKey>, Refusal> {
        if let Some(req) = step.require_present
            && self.held().get(req).and_then(Option::as_ref).is_none()
        {
            return Ok(None);
        }
        step.key_of_row(|pair| pair.left.eval(&|col: &TupleColumn| self.value(col)))
    }
}

fn right_key(row: &JoinedRow, step: &JoinStepSpec) -> Result<Option<JoinKey>, Refusal> {
    step.key_of_row(|pair| pair.right.eval(&|name: &String| row.get(name).unwrap_or(&NULL)))
}

fn composed_tuple_bytes(tuple: &ComposedTuple) -> u64 {
    let own = (std::mem::size_of::<ComposedTuple>() as u64).saturating_add(tuple.bytes().len() as u64);
    tuple.held().iter().fold(own, |acc, slot| {
        let slot_bytes = std::mem::size_of::<Option<JoinedRow>>() as u64;
        let row_bytes = slot.as_ref().map_or(0, |row| fields_bytes(row) as u64);
        acc.saturating_add(slot_bytes).saturating_add(row_bytes)
    })
}

fn checked_composed_tuple_bytes(tuple: &ComposedTuple) -> Result<u64, Refusal> {
    let own = u64::try_from(std::mem::size_of::<ComposedTuple>()).map_err(|_| Refusal::Overflow)?;
    let mut bytes = checked_add_u64(own, u64::try_from(tuple.bytes().len()).map_err(|_| Refusal::Overflow)?)?;
    let slot_bytes = u64::try_from(std::mem::size_of::<Option<JoinedRow>>()).map_err(|_| Refusal::Overflow)?;
    for slot in tuple.held() {
        bytes = checked_add_u64(bytes, slot_bytes)?;
        if let Some(row) = slot {
            let row_bytes = u64::try_from(fields_bytes(row)).map_err(|_| Refusal::Overflow)?;
            bytes = checked_add_u64(bytes, row_bytes)?;
        }
    }
    Ok(bytes)
}

fn checked_join_key_bytes(key: &JoinKey) -> Result<u64, Refusal> {
    u64::try_from(key.held_bytes()).map_err(|_| Refusal::Overflow)
}

fn checked_group_key_bytes(key: &GroupKey) -> Result<u64, Refusal> {
    let own = checked_add_u64(size_of::<GroupKey>() as u64, key.bytes().len() as u64)?;
    key.held().iter().try_fold(own, |bytes, value| {
        checked_add_u64(bytes, u64::try_from(value.held_bytes()).map_err(|_| Refusal::Overflow)?)
    })
}

fn checked_written_value_bytes(value: &WrittenValue) -> Result<u64, Refusal> {
    u64::try_from(value.as_value().held_bytes()).map_err(|_| Refusal::Overflow)
}

fn index_key_bytes(
    index: &BTreeMap<JoinKey, BTreeMap<ComposedTuple, i64>>,
    key: &JoinKey,
) -> Result<u64, Refusal> {
    let Some((stored, rows)) = index.get_key_value(key) else {
        return Ok(0);
    };
    let mut bytes = checked_add_u64(64, checked_join_key_bytes(stored)?)?;
    for row in rows.keys() {
        bytes = checked_add_u64(bytes, checked_add_u64(72, checked_composed_tuple_bytes(row)?)?)?;
    }
    Ok(bytes)
}

fn unkeyed_rows_bytes(unkeyed: &BTreeMap<ComposedTuple, i64>) -> Result<u64, Refusal> {
    let mut bytes = 0;
    for row in unkeyed.keys() {
        bytes = checked_add_u64(bytes, checked_add_u64(72, checked_composed_tuple_bytes(row)?)?)?;
    }
    Ok(bytes)
}

// A side changes membership only under its own input keys. Right-side
// edits can change left match counts, but cannot resize those fixed i64s.
fn changed_join_bytes(
    join: &DeltaJoin<JoinKey, ComposedTuple>,
    touched: &[BTreeSet<Option<JoinKey>>; 2],
) -> Result<u64, Refusal> {
    let mut bytes = 0;
    let sides = join.unkeyed().into_iter().zip(join.indexes()).zip([Some(&join.left_matched), None]);
    for (keys, ((unkeyed, rows), matches)) in touched.iter().zip(sides) {
        for key in keys {
            match key {
                None => bytes = checked_add_u64(bytes, unkeyed_rows_bytes(unkeyed)?)?,
                Some(key) => {
                    bytes = checked_add_u64(bytes, index_key_bytes(rows, key)?)?;
                    if let Some(matched) = matches {
                        bytes = checked_add_u64(bytes, index_key_bytes(matched, key)?)?;
                    }
                }
            }
        }
    }
    Ok(bytes)
}

fn stage_predicates(
    predicate: TuplePredicate<TupleColumn>,
    steps: &[JoinStepSpec],
    kinds: &impl Fn(&TupleColumn) -> Kind,
) -> Result<Vec<TuplePredicate<TupleColumn>>, Refusal> {
    let stage_steps: Vec<StageStep> = steps
        .iter()
        .map(|step| StageStep {
            mode: step.mode,
            fallible_eval: step.keys.iter().any(|pair| pair.left.can_fail(kinds))
                || step.on_predicate.as_ref().is_some_and(|on| on.can_fail(kinds)),
        })
        .collect();
    let declared_run: Vec<usize> = (0..steps.len()).collect();
    stages_for_steps(predicate, &stage_steps, &declared_run, kinds).map_err(|_| Refusal::InvalidPlan)
}

fn validate_emitted_relation(relation: usize, steps: &[JoinStepSpec]) -> Result<(), Refusal> {
    let is_inner_or_left = if relation == 0 {
        true
    } else {
        matches!(steps.get(relation - 1).ok_or(Refusal::InvalidPlan)?.mode, Mode::Inner | Mode::Left)
    };
    if !relational_step::emitted_relation_valid(relation, is_inner_or_left) {
        return Err(Refusal::InvalidPlan);
    }
    Ok(())
}

/// The values that a group shows for its key. `tied` names the columns whose number may be written in several forms. Each has
/// a cell behind the `measures` cells, which holds the first form of a row that the group has now.
fn shown_key<'g>(
    key: &'g GroupKey, cells: &'g [Cell<WrittenValue>], measures: usize, tied: &'g [usize],
) -> impl Iterator<Item = &'g Value> {
    key.held().iter().enumerate().map(move |(column, held)| {
        let cell = tied.iter().position(|named| *named == column).and_then(|at| cells.get(measures.checked_add(at)?));
        match cell {
            Some(Cell::Ordered(first)) => first.as_value(),
            _ => held,
        }
    })
}

fn shown_group(key: &GroupKey, cells: &[Cell<WrittenValue>], measures: usize, tied: &[usize]) -> Group {
    Group {
        key: shown_key(key, cells, measures, tied).cloned().collect(),
        measures: cells.iter().take(measures).map(cell_to_value).collect(),
    }
}

fn cell_to_value(cell: &Cell<WrittenValue>) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Integer(n) => Value::Int64(*n),
        Cell::Float(f) => Value::Float64(*f),
        Cell::Decimal { scale, unscaled } => Value::Decimal { scale: *scale, unscaled: *unscaled },
        Cell::Ordered(v) => v.as_value().clone(),
    }
}

fn measure_numeric_value(value: Value) -> Result<Cell<WrittenValue>, Refusal> {
    match value {
        Value::Null => Ok(Cell::Null),
        Value::Int64(n) => Ok(Cell::Integer(n)),
        Value::Float64(f) => Ok(Cell::Float(f)),
        Value::Decimal { scale, unscaled } => Ok(Cell::Decimal { scale, unscaled }),
        _ => Err(Refusal::InvalidMeasure),
    }
}

fn measure_float_value(value: Value) -> Result<Cell<WrittenValue>, Refusal> {
    match value {
        Value::Null => Ok(Cell::Null),
        Value::Float64(f) => Ok(Cell::Float(f)),
        _ => Err(Refusal::InvalidMeasure),
    }
}

fn measure_decimal_value(value: Value, target_scale: u8) -> Result<Cell<WrittenValue>, Refusal> {
    match value {
        Value::Null => Ok(Cell::Null),
        Value::Decimal { scale, unscaled } if relational_step::decimal_measure_fits(scale, target_scale) => {
            Ok(Cell::Decimal { scale, unscaled })
        }
        _ => Err(Refusal::InvalidMeasure),
    }
}

fn measure_extrema_value(value: Value) -> Result<Cell<WrittenValue>, Refusal> {
    // `check_types` refuses the view where the type is known. A fresh read of the same rows says which type it is.
    let held = WrittenValue::of(value.canonical()).map_err(|_| Refusal::InvalidMeasure)?;
    if held.as_value().is_null() { Ok(Cell::Null) } else { Ok(Cell::Ordered(held)) }
}

fn measure_count_cell(tuple: &ComposedTuple, measure: &RelationMeasure) -> Result<Cell<WrittenValue>, Refusal> {
    let read = |col: &TupleColumn| tuple.value(col);
    match measure {
        RelationMeasure::Count => Ok(Cell::Integer(1)),
        RelationMeasure::CountField(expr) => {
            let value = expr.eval(&read).map_err(scalar_error_to_refusal)?;
            if value.is_null() { Ok(Cell::Null) } else { Ok(Cell::Integer(1)) }
        }
        RelationMeasure::CountDistinct(expr) => {
            let value = expr.eval(&read).map_err(scalar_error_to_refusal)?;
            if value.is_null() { return Ok(Cell::Null); }
            WrittenValue::distinct(&value).map(Cell::Ordered).ok_or(Refusal::Overflow)
        }
        _ => Err(Refusal::InvalidMeasure),
    }
}

fn measure_cell(tuple: &ComposedTuple, measure: &RelationMeasure) -> Result<Cell<WrittenValue>, Refusal> {
    let read = |col: &TupleColumn| tuple.value(col);
    match measure {
        RelationMeasure::Count | RelationMeasure::CountField(_) | RelationMeasure::CountDistinct(_) => {
            measure_count_cell(tuple, measure)
        }
        RelationMeasure::Sum(expr) | RelationMeasure::Average(expr) => {
            measure_numeric_value(expr.eval(&read).map_err(scalar_error_to_refusal)?)
        }
        RelationMeasure::FloatSum(expr) => {
            measure_float_value(expr.eval(&read).map_err(scalar_error_to_refusal)?)
        }
        RelationMeasure::DecimalSum { expr, scale } => {
            measure_decimal_value(expr.eval(&read).map_err(scalar_error_to_refusal)?, *scale)
        }
        RelationMeasure::Min(expr) | RelationMeasure::Max(expr) => {
            measure_extrema_value(expr.eval(&read).map_err(scalar_error_to_refusal)?)
        }
    }
}

/// Whether a join step's right index holds every admitted row of that relation
/// (`Complete`, Tier 1) or only a bounded set of probed keys (`ProbedKeys`, Tier 2).
///
/// Under `ProbedKeys`, any incoming left key outside the tracked key set refuses
/// [`Refusal::KeyOutOfScope`] before mutating state so a partial right index can
/// never emit a wrong unmatched or missing-match delta.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PartnerScope {
    #[default]
    Complete,
    ProbedKeys(BTreeSet<JoinKey>),
}

/// Native multiway incremental join + filter + group-by-aggregate operator.
pub struct MaintainedRelation {
    spec: RelationSpec,
    stages: Vec<TuplePredicate<TupleColumn>>,
    /// Whether each stage can fail for a tuple. Such a stage judges the tuples that a commit leaves, and no other.
    failing_stages: Vec<bool>,
    joins: Vec<DeltaJoin<JoinKey, ComposedTuple>>,
    partner_scopes: Vec<PartnerScope>,
    /// The measures of each group, and behind them the least written form of each column of [`Self::tied_keys`].
    groups: Groups<GroupKey, WrittenValue>,
    /// The columns of the key whose number may be written in several forms.
    tied_keys: Vec<usize>,
    retained: u64,
    poisoned: bool,
}

fn validate_join_step_keys(step_idx: usize, step: &JoinStepSpec, steps: &[JoinStepSpec]) -> Result<(), Refusal> {
    for pair in &step.keys {
        pair.left.check().map_err(scalar_error_to_refusal)?;
        for col in pair.left.columns() {
            if !relational_step::join_col_relation_valid(col.relation, step_idx, false) {
                return Err(Refusal::InvalidPlan);
            }
            validate_emitted_relation(col.relation, steps)?;
        }
        pair.right.check().map_err(scalar_error_to_refusal)?;
    }
    Ok(())
}

fn validate_join_step_predicate(step_idx: usize, step: &JoinStepSpec, steps: &[JoinStepSpec]) -> Result<(), Refusal> {
    let Some(on_pred) = &step.on_predicate else { return Ok(()); };
    on_pred.check().map_err(|_| Refusal::InvalidPlan)?;
    for col in on_pred.columns() {
        if !relational_step::join_col_relation_valid(col.relation, step_idx, true) {
            return Err(Refusal::InvalidPlan);
        }
        if col.relation <= step_idx {
            validate_emitted_relation(col.relation, steps)?;
        }
    }
    Ok(())
}

fn validate_join_step(step_idx: usize, step: &JoinStepSpec, steps: &[JoinStepSpec]) -> Result<(), Refusal> {
    if !relational_step::join_step_keys_valid(step.non_equi, step.keys.len(), MAX_JOIN_KEYS) {
        return Err(Refusal::InvalidPlan);
    }
    if let Some(req) = step.require_present {
        if !relational_step::join_col_relation_valid(req, step_idx, false) {
            return Err(Refusal::InvalidPlan);
        }
        validate_emitted_relation(req, steps)?;
    }
    validate_join_step_keys(step_idx, step, steps)?;
    validate_join_step_predicate(step_idx, step, steps)
}

fn validate_group_by(spec: &RelationSpec) -> Result<(), Refusal> {
    for expr in &spec.group_by {
        expr.check().map_err(scalar_error_to_refusal)?;
        for col in expr.columns() {
            validate_emitted_relation(col.relation, &spec.steps)?;
        }
    }
    Ok(())
}

fn validate_group_and_measures(spec: &RelationSpec) -> Result<(), Refusal> {
    validate_group_by(spec)?;
    for measure in &spec.measures {
        if let RelationMeasure::DecimalSum { scale, .. } = measure
            && !relational_step::decimal_scale_valid(*scale, MAX_DECIMAL_PRECISION)
        {
            return Err(Refusal::InvalidPlan);
        }
        if let Some(expr) = measure.expr() {
            expr.check().map_err(scalar_error_to_refusal)?;
            for col in expr.columns() {
                validate_emitted_relation(col.relation, &spec.steps)?;
            }
        }
    }
    Ok(())
}

impl MaintainedRelation {
    /// A relation of whose columns nothing is known, so every comparison counts as one that can fail.
    pub fn new(spec: RelationSpec) -> Result<Self, Refusal> { Self::with_kinds(spec, &|_| Kind::Open) }

    /// `kinds` says what each column can hold. A condition that can't fail runs as early as its columns are there.
    pub fn with_kinds(spec: RelationSpec, kinds: &impl Fn(&TupleColumn) -> Kind) -> Result<Self, Refusal> {
        if !relational_step::spec_limits_valid(
            spec.steps.len(), MAX_RELATIONSHIPS, spec.measures.len(), spec.group_limit, spec.distinct_limit,
        ) {
            return Err(Refusal::InvalidPlan);
        }
        for (step_idx, step) in spec.steps.iter().enumerate() {
            validate_join_step(step_idx, step, &spec.steps)?;
        }
        validate_group_and_measures(&spec)?;
        let stages = stage_predicates(spec.matching.clone(), &spec.steps, kinds)?;
        let failing_stages = stages.iter().map(|stage| stage.can_fail(kinds)).collect();
        let joins = spec.steps.iter().map(|step| DeltaJoin::new(Join::of_mode(step.mode))).collect();
        let partner_scopes = vec![PartnerScope::Complete; spec.steps.len()];
        let tied_keys: Vec<usize> = spec.group_by.iter().enumerate()
            .filter_map(|(column, expr)| matches!(expr.outcome(kinds).1, Kind::Exact | Kind::Open).then_some(column))
            .collect();
        let reductions = spec.measures.iter().map(RelationMeasure::reduction)
            .chain(tied_keys.iter().map(|_| Reduction::Min)).collect();
        let mut groups = Groups::with_bounds(reductions, spec.group_limit, spec.distinct_limit)?;
        if relational_step::emits_empty_global(spec.group_by.is_empty(), spec.empty_global) {
            groups.finish(Some(whole_key()), |_, _, _| ())?.readable()?;
        }
        let mut relation = Self { spec, stages, failing_stages, joins, partner_scopes, groups, tied_keys, retained: 0, poisoned: false };
        relation.retained = relation.measure_retained_bytes()?;
        Ok(relation)
    }

    /// Declare the seeded partner scope (`Complete` or `ProbedKeys`) for join `step`.
    pub fn set_partner_scope(&mut self, step: usize, scope: PartnerScope) -> Result<(), Refusal> {
        let step_spec = self.spec.steps.get(step).ok_or(Refusal::InvalidPlan)?;
        if !relational_step::probed_scope_admitted(
            matches!(scope, PartnerScope::ProbedKeys(_)),
            step_spec.non_equi,
            step_spec.on_predicate.is_some(),
            step_spec.keys.iter().all(|pair| pair.right_column().is_some()),
        ) {
            return Err(Refusal::InvalidPlan);
        }
        let slot = self.partner_scopes.get_mut(step).ok_or(Refusal::InvalidPlan)?;
        let previous = std::mem::replace(slot, scope);
        match self.measure_retained_bytes() {
            Ok(bytes) => self.retained = bytes,
            Err(error) => {
                *self.partner_scopes.get_mut(step).ok_or(Refusal::InvalidPlan)? = previous;
                return Err(error);
            }
        }
        Ok(())
    }

    pub fn spec(&self) -> &RelationSpec {
        &self.spec
    }

    pub fn relation_count(&self) -> usize {
        self.spec.steps.len() + 1
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Live distinct value entries retained across all `CountDistinct` accumulators.
    pub fn distinct_entries(&self) -> usize {
        self.groups.distinct_entries()
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    fn partner_scopes_retained_bytes(&self) -> u64 {
        let mut bytes = 0u64;
        for scope in &self.partner_scopes {
            if let PartnerScope::ProbedKeys(keys) = scope {
                for key in keys {
                    bytes = bytes.saturating_add(64).saturating_add(key.held_bytes() as u64);
                }
            }
        }
        bytes
    }

    /// Total retained state bytes across all join indexes, tracked partner
    /// scopes, and group accumulators.
    pub fn retained_bytes(&self) -> u64 {
        if !self.poisoned { return self.retained; }
        let mut bytes = (std::mem::size_of_val(self) as u64).saturating_add(self.partner_scopes_retained_bytes());
        for join in &self.joins {
            bytes = bytes.saturating_add(join.retained_bytes(
                |key| key.held_bytes() as u64,
                composed_tuple_bytes,
            ));
        }
        bytes.saturating_add(self.groups.retained_bytes(
            |key| match checked_group_key_bytes(key) { Ok(b) => b, Err(_) => u64::MAX },
            |value| value.as_value().held_bytes() as u64,
        ))
    }

    /// Checked total retained state bytes across all join indexes, partner
    /// scopes, and group accumulators.
    pub fn checked_retained_bytes(&self) -> Result<u64, Refusal> {
        if self.poisoned { self.measure_retained_bytes() } else { Ok(self.retained) }
    }

    fn measure_retained_bytes(&self) -> Result<u64, Refusal> {
        let mut bytes = u64::try_from(std::mem::size_of_val(self)).map_err(|_| Refusal::Overflow)?;
        for join in &self.joins {
            bytes = checked_add_u64(
                bytes,
                join.checked_retained_bytes(checked_join_key_bytes, checked_composed_tuple_bytes)?,
            )?;
        }
        for scope in &self.partner_scopes {
            if let PartnerScope::ProbedKeys(keys) = scope {
                for key in keys {
                    bytes = checked_add_u64(bytes, 64)?;
                    bytes = checked_add_u64(bytes, checked_join_key_bytes(key)?)?;
                }
            }
        }
        bytes = checked_add_u64(
            bytes,
            self.groups.checked_retained_bytes(checked_group_key_bytes, checked_written_value_bytes)?,
        )?;
        Ok(bytes)
    }

    /// Exact checked `group_bytes` sum of currently live output groups without
    /// cloning, matching [`crate::query::group_page::checked_group_bytes`]
    /// over [`Self::snapshot_groups`]. Refuses [`Refusal::Poisoned`] or
    /// [`Refusal::Overflow`] when poisoned or while publish overflow is pending.
    pub fn snapshot_groups_bytes(&self) -> Result<u64, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        let mut total: u64 = 0;
        let group_header = u64::try_from(std::mem::size_of::<Group>()).map_err(|_| Refusal::MemoryBound)?;
        let value_header = u64::try_from(std::mem::size_of::<Value>()).map_err(|_| Refusal::MemoryBound)?;
        for (key, cells) in self.groups.live_groups_checked()? {
            total = checked_add_u64(total, group_header)?;
            for value in shown_key(key, cells, self.spec.measures.len(), &self.tied_keys) {
                let v_bytes = u64::try_from(value.held_bytes()).map_err(|_| Refusal::MemoryBound)?;
                total = checked_add_u64(total, v_bytes)?;
            }
            for cell in cells.iter().take(self.spec.measures.len()) {
                let cell_bytes = match cell {
                    Cell::Ordered(rv) => {
                        u64::try_from(rv.as_value().held_bytes()).map_err(|_| Refusal::MemoryBound)?
                    },
                    Cell::Null | Cell::Integer(_) | Cell::Float(_) | Cell::Decimal { .. } => value_header,
                };
                total = checked_add_u64(total, cell_bytes)?;
            }
        }
        Ok(total)
    }

    /// Applies one consolidated batch over all relations. The deltas are signed output groups, `-1` or `1`.
    ///
    /// Only an overflow at the publication is [`BatchAnswer::Held`]. Until a later batch restores the answer,
    /// [`Self::snapshot_groups`] and [`Self::snapshot_groups_bytes`] refuse [`Refusal::Overflow`]. Every other refusal
    /// poisons the operator.
    pub fn apply_batch(&mut self, batch: RelationBatch) -> BatchAnswer<Vec<(Group, i64)>> {
        let answer = match relational_step::apply_batch_gate(self.poisoned) {
            relational_step::BatchGate::Poisoned => BatchAnswer::Failed(Refusal::Poisoned),
            relational_step::BatchGate::Run => match self.apply_batch_inner(batch) {
                Ok(answer) => answer,
                Err(refusal) => BatchAnswer::Failed(refusal),
            },
        };
        self.poisoned = relational_step::next_poisoned(answer.is_failed());
        answer
    }

    fn filter_deferred_delta(
        stage: &TuplePredicate<TupleColumn>,
        delta: BTreeMap<ComposedTuple, i64>,
    ) -> Result<BTreeMap<ComposedTuple, i64>, Refusal> {
        let mut filtered_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
        for (tuple, weight) in delta {
            if weight == 0 {
                continue;
            }
            if stage.holds_checked(&|col: &TupleColumn| tuple.value(col)).map_err(scalar_error_to_refusal)? {
                filtered_delta.insert(tuple, weight);
            }
        }
        Ok(filtered_delta)
    }

    fn apply_stage0(&self, base_rows: BTreeMap<Shown<JoinedRow>, i64>) -> Result<BTreeMap<ComposedTuple, i64>, Refusal> {
        let stage0 = self.stages.first().ok_or(Refusal::InvalidPlan)?;
        let defer_stage0 = *self.failing_stages.first().ok_or(Refusal::InvalidPlan)?;
        let mut current_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
        for (row, weight) in base_rows {
            if weight == 0 { continue; }
            let tuple = ComposedTuple::base(row);
            let keep = defer_stage0 || stage0.is_trivial()
                || stage0.holds_checked(&|col: &TupleColumn| tuple.value(col)).map_err(scalar_error_to_refusal)?;
            if keep {
                consolidate_entry(&mut current_delta, tuple, weight)?;
            }
        }
        if defer_stage0 { Self::filter_deferred_delta(stage0, current_delta) } else { Ok(current_delta) }
    }

    fn check_probed_scope(
        scope: &PartnerScope,
        left_items: &[(Option<JoinKey>, ComposedTuple, i64)],
    ) -> Result<(), Refusal> {
        let PartnerScope::ProbedKeys(known) = scope else { return Ok(()); };
        for (key, _, weight) in left_items {
            let in_scope = match key { Some(k) => known.contains(k), None => false };
            if !relational_step::probed_key_admitted(*weight, key.is_some(), in_scope) {
                return Err(Refusal::KeyOutOfScope);
            }
        }
        Ok(())
    }

    fn prepare_join_items(
        step: &JoinStepSpec,
        current_delta: BTreeMap<ComposedTuple, i64>,
        right_rows: BTreeMap<Shown<JoinedRow>, i64>,
    ) -> Result<(Vec<(Option<JoinKey>, ComposedTuple, i64)>, Vec<(Option<JoinKey>, ComposedTuple, i64)>), Refusal> {
        let mut left_items = Vec::with_capacity(current_delta.len());
        for (tuple, weight) in current_delta {
            left_items.push((tuple.left_key(step)?, tuple, weight));
        }
        let mut right_items = Vec::with_capacity(right_rows.len());
        for (row, weight) in right_rows {
            if weight == 0 { continue; }
            right_items.push((right_key(row.held(), step)?, ComposedTuple::base(row), weight));
        }
        Ok((left_items, right_items))
    }

    fn record_touched_keys(
        items: [&[(Option<JoinKey>, ComposedTuple, i64)]; 2],
        fanout_remaining: &mut u64,
    ) -> Result<[BTreeSet<Option<JoinKey>>; 2], Refusal> {
        let mut touched = [BTreeSet::new(), BTreeSet::new()];
        for (keys, side) in touched.iter_mut().zip(items) {
            for (key, _, _) in side {
                if !keys.contains(key) {
                    let bytes = match key { Some(k) => checked_join_key_bytes(k)?, None => 0 };
                    let cost = relational_step::checked_add_budget(64, bytes).ok_or(Refusal::Overflow)?;
                    *fanout_remaining = relational_step::budget_deduct(*fanout_remaining, cost).ok_or(Refusal::MemoryBound)?;
                    keys.insert(key.clone());
                }
            }
        }
        Ok(touched)
    }

    fn eval_on_predicate(
        on_pred: &TuplePredicate<TupleColumn>,
        right_rel: usize,
        left_tuple: &ComposedTuple,
        right_wrapped: &ComposedTuple,
    ) -> Result<bool, Refusal> {
        let right_row = right_wrapped.held().first().and_then(Option::as_ref);
        let read = |col: &TupleColumn| {
            if col.relation == right_rel {
                right_row.and_then(|r| r.get(&col.field)).unwrap_or(&NULL)
            } else {
                left_tuple.value(col)
            }
        };
        on_pred.holds_checked(&read).map_err(scalar_error_to_refusal)
    }

    fn emit_joined_tuple(
        next_tuple: ComposedTuple,
        weight: i64,
        defer_post_filter: bool,
        post_filter: &TuplePredicate<TupleColumn>,
        fanout_remaining: &mut u64,
        next_delta: &mut BTreeMap<ComposedTuple, i64>,
    ) -> Result<(), Refusal> {
        let passes = defer_post_filter || post_filter.is_trivial()
            || post_filter.holds_checked(&|col: &TupleColumn| next_tuple.value(col)).map_err(scalar_error_to_refusal)?;
        if !passes { return Ok(()); }
        let base_cost = relational_step::checked_add_budget(checked_composed_tuple_bytes(&next_tuple)?, 72)
            .ok_or(Refusal::Overflow)?;
        let entry_cost = base_cost.checked_mul(relational_step::fanout_weight_factor(weight)).ok_or(Refusal::MemoryBound)?;
        *fanout_remaining = relational_step::budget_deduct(*fanout_remaining, entry_cost).ok_or(Refusal::Fanout)?;
        consolidate_entry(next_delta, next_tuple, weight)
    }

    fn apply_join_stage(
        &mut self,
        s: usize,
        current_delta: BTreeMap<ComposedTuple, i64>,
        right_rows: BTreeMap<Shown<JoinedRow>, i64>,
    ) -> Result<BTreeMap<ComposedTuple, i64>, Refusal> {
        if relational_step::skip_join_stage(current_delta.is_empty(), right_rows.is_empty()) {
            return Ok(current_delta);
        }
        let right_rel = s + 1;
        let retained = self.checked_retained_bytes()?;
        let mut fanout_remaining = relational_step::budget_deduct(self.spec.max_bytes, retained).ok_or(Refusal::MemoryBound)?;
        let step = self.spec.steps.get(s).ok_or(Refusal::InvalidPlan)?;
        let post_filter = self.stages.get(right_rel).ok_or(Refusal::InvalidPlan)?;
        let defer_post_filter = *self.failing_stages.get(right_rel).ok_or(Refusal::InvalidPlan)?;
        let emits_right = matches!(step.mode, Mode::Inner | Mode::Left);
        let (left_items, right_items) = Self::prepare_join_items(step, current_delta, right_rows)?;
        Self::check_probed_scope(self.partner_scopes.get(s).ok_or(Refusal::InvalidPlan)?, &left_items)?;
        let join = self.joins.get_mut(s).ok_or(Refusal::InvalidPlan)?;
        let touched = Self::record_touched_keys([&left_items, &right_items], &mut fanout_remaining)?;
        let unchanged = relational_step::budget_deduct(retained, changed_join_bytes(join, &touched)?).ok_or(Refusal::MemoryBound)?;
        let mut next_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
        let mut emit_joined = |left: Option<&ComposedTuple>, right: Option<&ComposedTuple>, weight: i64| -> Result<(), Refusal> {
            let next_tuple = left.ok_or(Refusal::InvalidPlan)?.extend(right, emits_right);
            Self::emit_joined_tuple(next_tuple, weight, defer_post_filter, post_filter, &mut fanout_remaining, &mut next_delta)
        };
        if let Some(on_pred) = step.on_predicate.as_ref().filter(|pred| !pred.is_trivial()) {
            join.apply_batch_where(left_items, right_items, |l, r| Self::eval_on_predicate(on_pred, right_rel, l, r), &mut emit_joined)?;
        } else {
            join.apply_batch(left_items, right_items, &mut emit_joined)?;
        }
        self.retained = relational_step::checked_add_budget(unchanged, changed_join_bytes(join, &touched)?).ok_or(Refusal::Overflow)?;
        if defer_post_filter { Self::filter_deferred_delta(post_filter, next_delta) } else { Ok(next_delta) }
    }

    fn build_group_cells(
        spec: &RelationSpec,
        tied_keys: &[usize],
        tuple: &ComposedTuple,
        key: &GroupKey,
        cells: &mut Vec<Cell<WrittenValue>>,
    ) -> Result<(), Refusal> {
        cells.clear();
        for measure in &spec.measures {
            cells.push(measure_cell(tuple, measure)?);
        }
        for column in tied_keys {
            let held = key.held().get(*column).ok_or(Refusal::InvalidPlan)?;
            // Only a number has several forms, and a group that holds one holds no value of another kind.
            let cell = match held {
                Value::Int64(_) | Value::Decimal { .. } => {
                    Cell::Ordered(WrittenValue::of(held.clone()).map_err(|_| Refusal::InvalidPlan)?)
                }
                _ => Cell::Null,
            };
            cells.push(cell);
        }
        Ok(())
    }

    fn apply_groups_stage(
        &mut self,
        current_delta: &BTreeMap<ComposedTuple, i64>,
    ) -> Result<BatchAnswer<Vec<(Group, i64)>>, Refusal> {
        let mut used_bytes = self.checked_retained_bytes()?;
        if !relational_step::memory_within_bound(used_bytes, self.spec.max_bytes) {
            return Err(Refusal::MemoryBound);
        }
        let mut cells = Vec::with_capacity(self.spec.measures.len().saturating_add(self.tied_keys.len()));
        for negative_pass in [true, false] {
            for (tuple, &weight) in current_delta {
                if !relational_step::group_pass_matches(weight, negative_pass) { continue; }
                let key_values: Vec<Value> = self.spec.group_by.iter()
                    .map(|expr| expr.eval(&|col: &TupleColumn| tuple.value(col)).map_err(scalar_error_to_refusal))
                    .collect::<Result<_, _>>()?;
                let key = group_key(key_values).ok_or(Refusal::Overflow)?;
                Self::build_group_cells(&self.spec, &self.tied_keys, tuple, &key, &mut cells)?;
                self.groups.change_with_budget(
                    key, &cells, weight, &mut used_bytes, self.spec.max_bytes,
                    checked_group_key_bytes, checked_written_value_bytes,
                )?;
            }
        }
        self.publish_groups_stage(used_bytes)
    }

    fn publish_groups_stage(&mut self, mut used_bytes: u64) -> Result<BatchAnswer<Vec<(Group, i64)>>, Refusal> {
        let global = relational_step::emits_empty_global(self.spec.group_by.is_empty(), self.spec.empty_global)
            .then(whole_key);
        let published = self.groups.finish_with_budget(
            global, &mut used_bytes, self.spec.max_bytes, checked_group_key_bytes, checked_written_value_bytes,
            |key, cells, weight| (shown_group(key, cells, self.spec.measures.len(), &self.tied_keys), weight),
        )?;
        self.retained = used_bytes;
        if !relational_step::memory_within_bound(used_bytes, self.spec.max_bytes) {
            return Err(Refusal::MemoryBound);
        }
        // The groups are found by the bytes of their keys, and a publication lists them as a fresh read does.
        let listed = |told| in_key_order(told, |(group, _): &(Group, i64)| &group.key);
        Ok(match published.answer() {
            BatchAnswer::Applied(told) => BatchAnswer::Applied(listed(told)),
            BatchAnswer::Restored(told) => BatchAnswer::Restored(listed(told)),
            answer => answer,
        })
    }

    fn apply_batch_inner(&mut self, mut batch: RelationBatch) -> Result<BatchAnswer<Vec<(Group, i64)>>, Refusal> {
        if !relational_step::batch_relations_in_range(batch.relations.keys().next_back().copied(), self.relation_count()) {
            return Err(Refusal::InvalidPlan);
        }
        let mut current_delta = match batch.relations.remove(&0) {
            Some(base_rows) => self.apply_stage0(base_rows)?,
            None => BTreeMap::new(),
        };
        for s in 0..self.spec.steps.len() {
            let right_rows = match batch.relations.remove(&(s + 1)) {
                Some(rows) => rows,
                None => BTreeMap::new(),
            };
            current_delta = self.apply_join_stage(s, current_delta, right_rows)?;
        }
        self.apply_groups_stage(&current_delta)
    }

    /// Current live groups in key order, identical to a fresh `JoinReduction::finish()`.
    /// Refuses [`Refusal::Overflow`] while a publish-stage overflow is pending.
    pub fn snapshot_groups(&self) -> Result<Vec<Group>, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        Ok(in_key_order(self
            .groups
            .live_groups_checked()?
            .map(|(key, cells)| shown_group(key, cells, self.spec.measures.len(), &self.tied_keys))
            .collect(), |group| &group.key))
    }

    /// Order and page the current maintained groups using RTDB's canonical
    /// [`order_groups`] (nulls last in both directions, full key ascending tie-break).
    pub fn page(
        &self,
        order: &[GroupOrder],
        after: Option<&[Value]>,
        size: usize,
    ) -> Result<GroupPage, Refusal> {
        let groups = self.snapshot_groups()?;
        order_groups(
            groups,
            (self.spec.group_by.len(), self.spec.measures.len()),
            order,
            after,
            size,
        )
        .map_err(|_| Refusal::InvalidPlan)
    }
}

/// One input slot (`0` base or `1..=N` join partner) of a [`RelationNodeSpec`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationInputSpec {
    /// Direct admitted table stream identified by `source_id` (`0..source_count`).
    Leaf { source_id: usize },
    /// Composed intermediate relation maintained incrementally from its own leaf sources.
    Intermediate(IntermediateSpec),
}

/// An incrementally maintained intermediate relation feeding a parent join slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IntermediateSpec {
    /// Grouped query whose live groups project into `JoinedRow`s for the parent.
    Query {
        node: Box<RelationNodeSpec>,
        dimension_names: Vec<String>,
        measure_names: Vec<String>,
        /// When `true`, the `"copies"` `Int64` measure supplies Z-set multiplicity
        /// (`>= 1`, removed from emitted row fields) and total expanded rows stay `<= max_rows`.
        counted: bool,
        /// Constant literal columns attached to every projected row (e.g. union tags).
        extend: BTreeMap<String, Value>,
        /// Maximum live (expanded, if `counted`) rows admitted in this intermediate.
        max_rows: usize,
    },
    /// Bag union (`UNION ALL`) of `2..=MAX_MAINTAINED_UNION_BRANCHES` intermediates.
    UnionAll {
        branches: Vec<IntermediateSpec>,
        /// Maximum combined live rows admitted across all branches.
        max_rows: usize,
    },
}

/// One grouped relation node together with its `steps.len() + 1` input sources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationNodeSpec {
    pub spec: RelationSpec,
    pub inputs: Vec<RelationInputSpec>,
}

/// The type of a column of a leaf source. A join on a column without one is refused.
pub type SourceTypes<'a> = dyn Fn(usize, &str) -> Option<ColumnType> + 'a;

/// Why a [`MaintainedTree`] is not defined.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Undefined {
    /// A join key has a type without an order. No row that is written later could be kept up.
    Key(KeyWithoutOrder),
    /// MIN or MAX measures a type without an order.
    Measure(KeyWithoutOrder),
    Refused(Refusal),
}

impl From<Refusal> for Undefined {
    fn from(refusal: Refusal) -> Self { Self::Refused(refusal) }
}

impl std::fmt::Display for Undefined {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Key(key) => key.fmt(out),
            Self::Measure(KeyWithoutOrder { column, kind }) => write!(out, "MIN or MAX of {column} asks which value comes first, \
                and a {kind} has no order. Name one of its fields, or a column of a type that has an order"),
            Self::Refused(refusal) => write!(out, "The maintained relation is refused: {refusal:?}"),
        }
    }
}

impl std::error::Error for Undefined {}

impl RelationInputSpec {
    /// What stands against `field` of this input as a join key.
    fn without_order(&self, field: &str, types: &SourceTypes<'_>) -> Option<KeyWithoutOrder> {
        match self {
            Self::Leaf { source_id } => match types(*source_id, field) {
                Some(ty) => KeyWithoutOrder::of_column(field, &ty),
                None => Some(KeyWithoutOrder::untyped(field)),
            },
            Self::Intermediate(inter) => inter.without_order(field, types),
        }
    }
}

impl IntermediateSpec {
    fn kind_of_measure(measure: &RelationMeasure, given: &impl Fn(&ScalarExpr<TupleColumn>) -> Kind) -> Kind {
        match measure {
            RelationMeasure::Count | RelationMeasure::CountField(_) | RelationMeasure::CountDistinct(_)
            | RelationMeasure::DecimalSum { .. } => Kind::Exact,
            RelationMeasure::FloatSum(_) => Kind::Float,
            RelationMeasure::Sum(expr) | RelationMeasure::Min(expr) | RelationMeasure::Max(expr) => given(expr),
            RelationMeasure::Average(_) => Kind::Open,
        }
    }

    /// What `field` of an output row can hold.
    fn kind_of(&self, field: &str, types: &SourceTypes<'_>) -> Kind {
        match self {
            Self::Query { node, dimension_names, measure_names, extend, .. } => {
                let given = |expr: &ScalarExpr<TupleColumn>| expr.outcome(&|named: &TupleColumn| kind_of(&node.inputs, named, types)).1;
                if let Some((_, expr)) = dimension_names.iter().zip(&node.spec.group_by).find(|(name, _)| *name == field) {
                    return given(expr);
                }
                match measure_names.iter().zip(&node.spec.measures).find(|(name, _)| *name == field) {
                    Some((_, measure)) => Self::kind_of_measure(measure, &given),
                    None => extend.get(field).map_or(Kind::Open, Kind::of_value),
                }
            },
            Self::UnionAll { branches, .. } =>
                branches.iter().fold(Kind::Null, |kind, branch| kind.or(branch.kind_of(field, types))),
        }
    }

    fn query_without_order(
        node: &RelationNodeSpec,
        dimension_names: &[String],
        measure_names: &[String],
        extend: &BTreeMap<String, Value>,
        field: &str,
        types: &SourceTypes<'_>,
    ) -> Option<KeyWithoutOrder> {
        let dimensions = dimension_names.iter().zip(&node.spec.group_by);
        let extrema = measure_names.iter().zip(&node.spec.measures).filter_map(|(name, measure)| match measure {
            RelationMeasure::Min(expr) | RelationMeasure::Max(expr) => Some((name, expr)),
            _ => None,
        });
        let constant = extend.get(field).cloned().map(ScalarExpr::Literal);
        match dimensions.chain(extrema).find(|(name, _)| name.as_str() == field).map(|(_, expr)| expr).or(constant.as_ref()) {
            Some(expr) => node.key_without_order(expr, types).map(|key| KeyWithoutOrder { column: field.to_owned(), ..key }),
            // Every other measure is a number.
            None if measure_names.iter().any(|name| name == field) => None,
            None => Some(KeyWithoutOrder::untyped(field)),
        }
    }

    fn without_order(&self, field: &str, types: &SourceTypes<'_>) -> Option<KeyWithoutOrder> {
        match self {
            Self::Query { node, dimension_names, measure_names, extend, .. } => {
                Self::query_without_order(node, dimension_names, measure_names, extend, field, types)
            }
            Self::UnionAll { branches, .. } => branches.iter().find_map(|branch| branch.without_order(field, types)),
        }
    }

    fn check_types(&self, types: &SourceTypes<'_>, depth: usize) -> Result<(), Undefined> {
        match self {
            Self::Query { node, .. } => node.check_types(types, depth),
            Self::UnionAll { branches, .. } => {
                let depth = depth.saturating_add(1);
                if !relational_step::intermediate_depth_valid(depth, MAX_MAINTAINED_INTERMEDIATE_DEPTH) {
                    return Err(Refusal::InvalidPlan.into());
                }
                branches.iter().try_for_each(|branch| branch.check_types(types, depth))
            },
        }
    }
}

/// What a column of the inputs can hold.
fn kind_of(inputs: &[RelationInputSpec], named: &TupleColumn, types: &SourceTypes<'_>) -> Kind {
    match inputs.get(named.relation) {
        Some(RelationInputSpec::Leaf { source_id }) => Kind::of_type(types(*source_id, &named.field).as_ref()),
        Some(RelationInputSpec::Intermediate(inter)) => inter.kind_of(&named.field, types),
        None => Kind::Open,
    }
}

impl RelationNodeSpec {
    fn key_without_order(&self, expr: &ScalarExpr<TupleColumn>, types: &SourceTypes<'_>) -> Option<KeyWithoutOrder> {
        KeyWithoutOrder::of_expr(expr, &|named: &TupleColumn| {
            self.inputs.get(named.relation)?.without_order(&named.field, types)
        })
    }

    fn check_step_key_types(&self, types: &SourceTypes<'_>) -> Result<(), Undefined> {
        for (step, joined) in self.spec.steps.iter().zip(self.inputs.iter().skip(1)) {
            for pair in &step.keys {
                let right = |name: &String| joined.without_order(name, types);
                if let Some(key) = self.key_without_order(&pair.left, types).or_else(|| KeyWithoutOrder::of_expr(&pair.right, &right)) {
                    return Err(Undefined::Key(key));
                }
            }
        }
        Ok(())
    }

    fn check_measure_types(&self, types: &SourceTypes<'_>) -> Result<(), Undefined> {
        for measure in &self.spec.measures {
            let (RelationMeasure::Min(expr) | RelationMeasure::Max(expr)) = measure else { continue };
            if let Some(measured) = self.key_without_order(expr, types).filter(KeyWithoutOrder::is_of_known_type) {
                return Err(Undefined::Measure(measured));
            }
        }
        Ok(())
    }

    /// Refuses a join key, and a MIN or MAX, whose type has no order, here and in every intermediate, inner ones first. A
    /// measure of an unknown type passes, and its values are judged row by row.
    fn check_types(&self, types: &SourceTypes<'_>, depth: usize) -> Result<(), Undefined> {
        let below = depth.saturating_add(1);
        if !relational_step::intermediate_depth_valid(below, MAX_MAINTAINED_INTERMEDIATE_DEPTH.saturating_add(1)) {
            return Err(Refusal::InvalidPlan.into());
        }
        for input in &self.inputs {
            if let RelationInputSpec::Intermediate(inter) = input { inter.check_types(types, below)?; }
        }
        self.check_step_key_types(types)?;
        self.check_measure_types(types)
    }
}

enum RelationInputNode {
    Leaf { source_id: usize },
    Intermediate(IntermediateNode),
}

enum IntermediateNode {
    Query {
        node: Box<RelationNode>,
        dimension_names: Vec<String>,
        measure_names: Vec<String>,
        counted: bool,
        extend: BTreeMap<String, Value>,
        live_rows: HeldRows,
    },
    UnionAll {
        branches: Vec<IntermediateNode>,
        live_rows: HeldRows,
    },
}

struct RelationNode {
    relation: MaintainedRelation,
    inputs: Vec<RelationInputNode>,
}

fn parse_counted_copies(val: &Value) -> Result<i64, Refusal> {
    let (is_int64, n) = match val {
        Value::Int64(n) => (true, *n),
        _ => (false, 0),
    };
    match relational_step::counted_multiplicity(true, is_int64, n) {
        relational_step::MultiplicityVerdict::Copies(c) => Ok(c),
        relational_step::MultiplicityVerdict::FixedOne | relational_step::MultiplicityVerdict::Invalid => {
            Err(Refusal::InvalidMultiplicity)
        }
    }
}

fn project_intermediate_measures(
    row: &mut JoinedRow,
    measure_names: &[String],
    measures: Vec<Value>,
    counted: bool,
) -> Result<i64, Refusal> {
    let mut copies: Option<i64> = None;
    for (name, val) in measure_names.iter().zip(measures) {
        if counted && name == "copies" {
            copies = Some(parse_counted_copies(&val)?);
        } else {
            row.insert(name.clone(), val);
        }
    }
    if counted { copies.ok_or(Refusal::InvalidPlan) } else { Ok(1) }
}

fn project_intermediate_group(
    group: Group,
    dimension_names: &[String],
    measure_names: &[String],
    counted: bool,
    extend: &BTreeMap<String, Value>,
) -> Result<(Shown<JoinedRow>, i64), Refusal> {
    if !relational_step::project_group_arities_match(
        group.key.len(), dimension_names.len(), group.measures.len(), measure_names.len(),
    ) {
        return Err(Refusal::InvalidPlan);
    }
    let mut row = JoinedRow::new();
    for (name, val) in dimension_names.iter().zip(group.key) {
        row.insert(name.clone(), val);
    }
    let mult = project_intermediate_measures(&mut row, measure_names, group.measures, counted)?;
    for (name, val) in extend {
        row.insert(name.clone(), val.clone());
    }
    Ok((shown_row(row)?, mult))
}

fn check_unique_field_names(
    dimension_names: &[String],
    measure_names: &[String],
    extend: &BTreeMap<String, Value>,
) -> Result<(), Refusal> {
    let mut names = BTreeSet::new();
    for name in dimension_names.iter().chain(measure_names).chain(extend.keys()) {
        if name.is_empty() || !names.insert(name.as_str()) {
            return Err(Refusal::InvalidPlan);
        }
    }
    Ok(())
}

impl IntermediateNode {
    fn build(
        spec: IntermediateSpec,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
        types: &SourceTypes<'_>,
    ) -> Result<(Self, BTreeMap<Shown<JoinedRow>, i64>), Refusal> {
        if !relational_step::intermediate_depth_valid(depth, MAX_MAINTAINED_INTERMEDIATE_DEPTH) {
            return Err(Refusal::InvalidPlan);
        }
        match spec {
            IntermediateSpec::Query { node, dimension_names, measure_names, counted, extend, max_rows } => {
                Self::build_query(*node, dimension_names, measure_names, counted, extend, max_rows, depth, seen_sources, types)
            }
            IntermediateSpec::UnionAll { branches, max_rows } => {
                Self::build_union_all(branches, max_rows, depth, seen_sources, types)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_query(
        node_spec: RelationNodeSpec,
        dimension_names: Vec<String>,
        measure_names: Vec<String>,
        counted: bool,
        extend: BTreeMap<String, Value>,
        max_rows: usize,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
        types: &SourceTypes<'_>,
    ) -> Result<(Self, BTreeMap<Shown<JoinedRow>, i64>), Refusal> {
        let has_copies = measure_names.iter().any(|n| n == "copies");
        if !relational_step::query_intermediate_valid(
            max_rows, dimension_names.len(), node_spec.spec.group_by.len(),
            measure_names.len(), node_spec.spec.measures.len(),
            counted, node_spec.spec.empty_global, has_copies,
        ) {
            return Err(Refusal::InvalidPlan);
        }
        check_unique_field_names(&dimension_names, &measure_names, &extend)?;
        let built = RelationNode::build(node_spec, depth, seen_sources, types)?;
        let mut initial_rows: BTreeMap<Shown<JoinedRow>, i64> = BTreeMap::new();
        let mut live_rows = HeldRows::within(max_rows);
        for group in built.relation.snapshot_groups()? {
            let (row, mult) = project_intermediate_group(group, &dimension_names, &measure_names, counted, &extend)?;
            live_rows.take_row(mult)?;
            consolidate_entry(&mut initial_rows, row, mult)?;
        }
        Ok((Self::Query { node: Box::new(built), dimension_names, measure_names, counted, extend, live_rows }, initial_rows))
    }

    fn build_union_all(
        branches: Vec<IntermediateSpec>,
        max_rows: usize,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
        types: &SourceTypes<'_>,
    ) -> Result<(Self, BTreeMap<Shown<JoinedRow>, i64>), Refusal> {
        if !relational_step::union_intermediate_valid(max_rows, branches.len(), MAX_MAINTAINED_UNION_BRANCHES) {
            return Err(Refusal::InvalidPlan);
        }
        let mut built_branches = Vec::with_capacity(branches.len());
        let mut initial_rows: BTreeMap<Shown<JoinedRow>, i64> = BTreeMap::new();
        let mut live_rows = HeldRows::within(max_rows);
        for branch in branches {
            let (node, init) = Self::build(branch, depth + 1, seen_sources, types)?;
            for (row, weight) in init {
                live_rows.take_row(weight)?;
                consolidate_entry(&mut initial_rows, row, weight)?;
            }
            built_branches.push(node);
        }
        Ok((Self::UnionAll { branches: built_branches, live_rows }, initial_rows))
    }

    fn set_source_partner_scope(&mut self, source_id: usize, scope: &PartnerScope) -> Result<bool, Refusal> {
        match self {
            Self::Query { node, .. } => node.set_source_partner_scope(source_id, scope),
            Self::UnionAll { branches, .. } => {
                for branch in branches {
                    if branch.set_source_partner_scope(source_id, scope)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            },
        }
    }

    fn retained_bytes(&self) -> u64 {
        match self {
            Self::Query { node, .. } => {
                (std::mem::size_of_val(self) as u64).saturating_add(node.retained_bytes())
            },
            Self::UnionAll { branches, .. } => branches.iter().fold(
                std::mem::size_of_val(self) as u64,
                |acc, branch| acc.saturating_add(branch.retained_bytes()),
            ),
        }
    }

    fn checked_retained_bytes(&self) -> Result<u64, Refusal> {
        let base = u64::try_from(std::mem::size_of_val(self)).map_err(|_| Refusal::Overflow)?;
        match self {
            Self::Query { node, .. } => checked_add_u64(base, node.checked_retained_bytes()?),
            Self::UnionAll { branches, .. } => {
                let mut total = base;
                for branch in branches {
                    total = checked_add_u64(total, branch.checked_retained_bytes()?)?;
                }
                Ok(total)
            },
        }
    }

    fn distinct_entries(&self) -> usize {
        match self {
            Self::Query { node, .. } => node.distinct_entries(),
            Self::UnionAll { branches, .. } => branches
                .iter()
                .fold(0usize, |acc, branch| acc.saturating_add(branch.distinct_entries())),
        }
    }

    fn apply_query(
        node: &mut RelationNode,
        dimension_names: &[String],
        measure_names: &[String],
        counted: bool,
        extend: &BTreeMap<String, Value>,
        live_rows: &mut HeldRows,
        batch: &mut RelationBatch,
    ) -> Result<BTreeMap<Shown<JoinedRow>, i64>, Refusal> {
        let group_deltas = node.apply_strict(batch)?;
        let mut row_deltas: BTreeMap<Shown<JoinedRow>, i64> = BTreeMap::new();
        let mut moved = RowsMoved::none();
        for (group, weight) in group_deltas {
            if weight == 0 { continue; }
            let (row, mult) = project_intermediate_group(group, dimension_names, measure_names, counted, extend)?;
            let effective = weight.checked_mul(mult).ok_or(Refusal::Overflow)?;
            moved.add(effective)?;
            consolidate_entry(&mut row_deltas, row, effective)?;
        }
        live_rows.take(moved)?;
        Ok(row_deltas)
    }

    fn apply_union_all(
        branches: &mut [IntermediateNode],
        live_rows: &mut HeldRows,
        batch: &mut RelationBatch,
    ) -> Result<BTreeMap<Shown<JoinedRow>, i64>, Refusal> {
        let mut combined: BTreeMap<Shown<JoinedRow>, i64> = BTreeMap::new();
        let mut moved = RowsMoved::none();
        for branch in branches {
            for (row, weight) in branch.apply(batch)? {
                if weight == 0 { continue; }
                moved.add(weight)?;
                consolidate_entry(&mut combined, row, weight)?;
            }
        }
        live_rows.take(moved)?;
        Ok(combined)
    }

    fn apply(&mut self, batch: &mut RelationBatch) -> Result<BTreeMap<Shown<JoinedRow>, i64>, Refusal> {
        match self {
            Self::Query { node, dimension_names, measure_names, counted, extend, live_rows } => {
                Self::apply_query(node, dimension_names, measure_names, *counted, extend, live_rows, batch)
            }
            Self::UnionAll { branches, live_rows } => Self::apply_union_all(branches, live_rows, batch),
        }
    }
}

impl RelationNode {
    fn build(
        spec: RelationNodeSpec,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
        types: &SourceTypes<'_>,
    ) -> Result<Self, Refusal> {
        if spec.inputs.len() != spec.spec.steps.len() + 1 {
            return Err(Refusal::InvalidPlan);
        }
        let mut relation = MaintainedRelation::with_kinds(spec.spec, &|named: &TupleColumn| kind_of(&spec.inputs, named, types))?;
        let mut inputs = Vec::with_capacity(spec.inputs.len());
        let mut initial_batch = RelationBatch::new();
        for (ordinal, input) in spec.inputs.into_iter().enumerate() {
            match input {
                RelationInputSpec::Leaf { source_id } => {
                    if !seen_sources.insert(source_id) {
                        return Err(Refusal::InvalidPlan);
                    }
                    inputs.push(RelationInputNode::Leaf { source_id });
                },
                RelationInputSpec::Intermediate(inter) => {
                    let (node, init_rows) = IntermediateNode::build(inter, depth + 1, seen_sources, types)?;
                    for (row, weight) in init_rows {
                        initial_batch.take(ordinal, row, weight)?;
                    }
                    inputs.push(RelationInputNode::Intermediate(node));
                },
            }
        }
        if !initial_batch.is_empty() {
            relation.apply_batch(initial_batch).settled()?;
        }
        Ok(Self { relation, inputs })
    }

    fn set_source_partner_scope(&mut self, source_id: usize, scope: &PartnerScope) -> Result<bool, Refusal> {
        for (ordinal, input) in self.inputs.iter_mut().enumerate() {
            match input {
                RelationInputNode::Leaf { source_id: id } if *id == source_id => {
                    let step = ordinal.checked_sub(1).ok_or(Refusal::InvalidPlan)?;
                    self.relation.set_partner_scope(step, scope.clone())?;
                    return Ok(true);
                },
                RelationInputNode::Leaf { .. } => {},
                RelationInputNode::Intermediate(inter) => {
                    if inter.set_source_partner_scope(source_id, scope)? {
                        return Ok(true);
                    }
                },
            }
        }
        Ok(false)
    }

    fn retained_bytes(&self) -> u64 {
        let mut bytes = self.relation.retained_bytes();
        for input in &self.inputs {
            if let RelationInputNode::Intermediate(inter) = input {
                bytes = bytes.saturating_add(inter.retained_bytes());
            }
        }
        bytes
    }

    fn checked_retained_bytes(&self) -> Result<u64, Refusal> {
        let mut bytes = self.relation.checked_retained_bytes()?;
        for input in &self.inputs {
            if let RelationInputNode::Intermediate(inter) = input {
                bytes = checked_add_u64(bytes, inter.checked_retained_bytes()?)?;
            }
        }
        Ok(bytes)
    }

    fn distinct_entries(&self) -> usize {
        let mut count = self.relation.distinct_entries();
        for input in &self.inputs {
            if let RelationInputNode::Intermediate(inter) = input {
                count = count.saturating_add(inter.distinct_entries());
            }
        }
        count
    }

    /// The change of each input of this node. After a refusal an intermediate may hold a change that this node never
    /// receives, so the caller discards the whole tree.
    fn gather(&mut self, batch: &mut RelationBatch) -> Result<RelationBatch, Refusal> {
        let mut local = RelationBatch::new();
        for (ordinal, input) in self.inputs.iter_mut().enumerate() {
            match input {
                RelationInputNode::Leaf { source_id } => {
                    if let Some(rows) = batch.relations.remove(source_id) {
                        for (row, weight) in rows {
                            local.take(ordinal, row, weight)?;
                        }
                    }
                },
                RelationInputNode::Intermediate(inter) => {
                    for (row, weight) in inter.apply(batch)? {
                        local.take(ordinal, row, weight)?;
                    }
                },
            }
        }
        Ok(local)
    }

    /// An intermediate node has no later batch that could take back an overflow, so it refuses for good.
    fn apply_strict(&mut self, batch: &mut RelationBatch) -> Result<Vec<(Group, i64)>, Refusal> {
        let local = self.gather(batch)?;
        if local.is_empty() { return Ok(Vec::new()); }
        self.relation.apply_batch(local).settled()
    }
}

/// Composable tree of incrementally maintained relational operators supporting
/// flat `0..=7` join queries as well as nested `base_input`, `right_input`,
/// `UnionAll`, and `counted` intermediates up to [`MAX_MAINTAINED_INTERMEDIATE_DEPTH`].
pub struct MaintainedTree {
    root: RelationNode,
    source_count: usize,
    max_bytes: u64,
    poisoned: bool,
}

impl MaintainedTree {
    /// Construct and validate a [`MaintainedTree`] whose leaf inputs form the
    /// contiguous source range `0..source_count`. `types` gives the type of a source's column. A join on a column whose
    /// type has no order, or is not named, is refused here, and not at the first row that holds such a value.
    pub fn new(root_spec: RelationNodeSpec, max_bytes: u64, types: &SourceTypes<'_>) -> Result<Self, Undefined> {
        root_spec.check_types(types, 0)?;
        let mut seen_sources = BTreeSet::new();
        let root = RelationNode::build(root_spec, 0, &mut seen_sources, types)?;
        let source_count = seen_sources.len();
        let contiguous = seen_sources.iter().enumerate().all(|(expected, &actual)| expected == actual);
        if !relational_step::tree_sources_contiguous(source_count, contiguous) {
            return Err(Refusal::InvalidPlan.into());
        }
        let tree = Self { root, source_count, max_bytes, poisoned: false };
        if !relational_step::memory_within_bound(tree.checked_retained_bytes()?, max_bytes) {
            return Err(Refusal::MemoryBound.into());
        }
        Ok(tree)
    }

    /// Wrap a single flat [`RelationSpec`] (depth 0, leaf inputs `0..=steps.len()`).
    #[cfg(test)]
    pub fn from_flat(spec: RelationSpec) -> Result<Self, Undefined> {
        let max_bytes = spec.max_bytes;
        let inputs = (0..=spec.steps.len())
            .map(|source_id| RelationInputSpec::Leaf { source_id })
            .collect();
        Self::new(RelationNodeSpec { spec, inputs }, max_bytes, &|_, _| Some(ColumnType::Utf8))
    }

    /// Declare the seeded partner scope (`Complete` or `ProbedKeys`) for the
    /// leaf partner identified by `source_id`.
    pub fn set_source_partner_scope(
        &mut self,
        source_id: usize,
        scope: PartnerScope,
    ) -> Result<(), Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        if !self.root.set_source_partner_scope(source_id, &scope)? {
            return Err(Refusal::InvalidPlan);
        }
        Ok(())
    }

    pub fn source_count(&self) -> usize {
        self.source_count
    }

    pub fn group_count(&self) -> usize {
        self.root.relation.group_count()
    }

    /// Total live distinct value entries across root and all nested intermediates.
    pub fn distinct_entries(&self) -> usize {
        self.root.distinct_entries()
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn retained_bytes(&self) -> u64 {
        (std::mem::size_of_val(self) as u64).saturating_add(self.root.retained_bytes())
    }

    pub fn checked_retained_bytes(&self) -> Result<u64, Refusal> {
        let base = u64::try_from(std::mem::size_of_val(self)).map_err(|_| Refusal::Overflow)?;
        checked_add_u64(base, self.root.checked_retained_bytes()?)
    }

    /// Exact checked `group_bytes` sum of live root output groups without cloning.
    /// Refuses [`Refusal::Poisoned`] or [`Refusal::Overflow`] when poisoned or
    /// while a root publish overflow is pending.
    pub fn snapshot_groups_bytes(&self) -> Result<u64, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        self.root.relation.snapshot_groups_bytes()
    }

    /// Applies one consolidated batch of the leaf sources `0..source_count`, bottom-up through all intermediates.
    ///
    /// Only an overflow at the publication of the root is [`BatchAnswer::Held`]: the tree is whole, and its reads refuse
    /// [`Refusal::Overflow`] until a later batch restores the answer. An overflow inside an intermediate, like every other
    /// refusal, poisons the tree and is [`BatchAnswer::Failed`].
    pub fn apply_batch(&mut self, batch: RelationBatch) -> BatchAnswer<Vec<(Group, i64)>> {
        let answer = match relational_step::apply_batch_gate(self.poisoned) {
            relational_step::BatchGate::Poisoned => BatchAnswer::Failed(Refusal::Poisoned),
            relational_step::BatchGate::Run => match self.apply_within_bounds(batch) {
                Ok(answer) => answer,
                Err(refusal) => BatchAnswer::Failed(refusal),
            },
        };
        self.poisoned = relational_step::next_poisoned(answer.is_failed());
        answer
    }

    fn apply_within_bounds(&mut self, mut batch: RelationBatch) -> Result<BatchAnswer<Vec<(Group, i64)>>, Refusal> {
        if !relational_step::batch_relations_in_range(batch.relations.keys().next_back().copied(), self.source_count) {
            return Err(Refusal::InvalidPlan);
        }
        let local = self.root.gather(&mut batch)?;
        let answer = self.root.relation.apply_batch(local);
        if !answer.is_failed() && !relational_step::memory_within_bound(self.checked_retained_bytes()?, self.max_bytes) {
            return Err(Refusal::MemoryBound);
        }
        Ok(answer)
    }

    /// Current live root groups in key order, matching fresh snapshot folding.
    pub fn snapshot_groups(&self) -> Result<Vec<Group>, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        self.root.relation.snapshot_groups()
    }

    /// Order and page the current maintained root groups via [`order_groups`].
    pub fn page(
        &self,
        order: &[GroupOrder],
        after: Option<&[Value]>,
        size: usize,
    ) -> Result<GroupPage, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        self.root.relation.page(order, after, size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        filter::Compare,
        model::F64,
        query::{
            group_page::GroupTerm,
            tuple_expr::{CaseBranch, ScalarOp},
            tuple_predicate::Operand,
        },
        workspace::OPERATOR_STATE_BYTES,
    };

    fn row(fields: &[(&str, Value)]) -> JoinedRow {
        fields.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect()
    }

    fn applied(answer: BatchAnswer<Vec<(Group, i64)>>) -> Vec<(Group, i64)> {
        match answer {
            BatchAnswer::Applied(deltas) => deltas,
            other => panic!("the batch is applied, not {other:?}"),
        }
    }

    fn text(s: &str) -> Value {
        Value::Utf8(s.to_owned())
    }

    fn col(relation: usize, field: &str) -> TupleColumn {
        TupleColumn { relation, field: field.to_owned() }
    }

    fn col_expr(relation: usize, field: &str) -> ScalarExpr<TupleColumn> {
        ScalarExpr::Column(col(relation, field))
    }

    /// The bags hold a row under its bytes. They tell two rows apart exactly where the order of the rows did, and so do the
    /// bytes of the tuples that a join makes of them.
    #[test]
    fn the_bytes_of_a_row_tell_apart_what_its_values_do() {
        let float = |bits: u64| Value::Float64(F64(f64::from_bits(bits)));
        let narrow = |bits: u32| Value::Vector(vec![crate::model::F32(f32::from_bits(bits))]);
        let decimal = |scale, unscaled| Value::Decimal { scale, unscaled };
        let nans = [0x7ff8_0000_0000_0000, 0x7ff8_0000_0000_1234, 0xfff0_0000_0000_0001];
        let mut values: Vec<Value> = nans.into_iter().chain([0, 1 << 63, 1f64.to_bits()]).map(float).collect();
        values.extend([0x7fc0_0000, 0xff80_0001, 0, 1 << 31].map(narrow));
        values.extend([Value::Null, Value::Bool(false), Value::Bool(true), Value::Int64(1), Value::Int64(-1), Value::Timestamp(1)]);
        values.extend([decimal(0, 1), decimal(1, 10), decimal(2, 100), text(""), text("a"), Value::Binary(vec![]), Value::Id(vec![])]);
        values.extend([Value::List(vec![]), Value::List(vec![float(nans[1])]), Value::List(vec![float(nans[2])])]);
        values.extend([Value::Point { lon: F64(f64::NAN), lat: F64(-0.0) }, Value::Point { lon: F64(f64::from_bits(nans[1])), lat: F64(0.0) }]);
        let mut rows: Vec<JoinedRow> = values.iter().map(|value| row(&[("a", value.clone())])).collect();
        rows.extend(values.iter().take(4).map(|value| row(&[("", value.clone())])));
        rows.extend([row(&[]), row(&[("a", Value::Null), ("b", Value::Null)])]);
        let absent = ComposedTuple::base(shown_row(row(&[])).unwrap()).extend(None, true);
        for left in &rows {
            for right in &rows {
                let [one, other] = [left, right].map(|row| shown_row(row.clone()).unwrap());
                assert_eq!(one == other, left == right, "{left:?} {right:?}");
                let [one, other] = [one, other].map(ComposedTuple::base);
                assert_eq!(one == other, left == right, "{left:?} {right:?}");
                let tuples = [one.extend(Some(&other), true), other.extend(Some(&one), true)];
                assert_eq!(tuples[0] == tuples[1], left == right, "{left:?} {right:?}");
                assert!(one.extend(Some(&other), true) != one.extend(None, true));
                assert!(one.extend(Some(&other), false) == one.extend(None, true));
                assert_eq!(one.extend(None, true) == absent, left.is_empty());
            }
        }
    }

    /// Independent nested-loop snapshot oracle over a 2-join chain
    /// (`orders -> customers -> regions`) followed by `order_groups`.
    fn snapshot_chain(
        orders: &[JoinedRow],
        customers: &[JoinedRow],
        regions: &[JoinedRow],
        customer_mode: Mode,
        region_mode: Mode,
        matching: TuplePredicate<TupleColumn>,
        order: &[GroupOrder],
    ) -> Vec<Group> {
        let mut mid_tuples: Vec<(JoinedRow, Option<JoinedRow>)> = Vec::new();
        for o in orders {
            let key = o.get("customer").filter(|v| !v.is_null());
            let mut matched = false;
            if let Some(k) = key {
                for c in customers {
                    if c.get("number") == Some(k) {
                        matched = true;
                        mid_tuples.push((o.clone(), Some(c.clone())));
                    }
                }
            }
            if !matched && customer_mode == Mode::Left {
                mid_tuples.push((o.clone(), None));
            }
        }
        let mut acc: BTreeMap<WrittenValue, (i64, i64, Option<i64>, Option<i64>)> = BTreeMap::new();
        for (o, c) in mid_tuples {
            let key = c.as_ref().and_then(|c| c.get("region")).filter(|v| !v.is_null());
            let mut matched = false;
            let mut emit = |r: Option<&JoinedRow>| {
                let tuple = ComposedTuple::new(vec![Some(o.clone()), c.clone(), r.cloned()], Vec::new());
                if !matching.holds(&|col: &TupleColumn| tuple.value(col)) {
                    return;
                }
                let territory = r.and_then(|r| r.get("territory")).cloned().unwrap_or(Value::Null);
                let cents = match o.get("cents") {
                    Some(Value::Int64(n)) => Some(*n),
                    _ => None,
                };
                let entry = acc.entry(WrittenValue::of(territory).unwrap()).or_insert((0, 0, None, None));
                entry.0 += 1;
                if let Some(v) = cents {
                    entry.1 += v;
                    entry.2 = Some(entry.2.map_or(v, |m| m.min(v)));
                    entry.3 = Some(entry.3.map_or(v, |m| m.max(v)));
                }
            };
            if let Some(k) = key {
                for r in regions {
                    if r.get("code") == Some(k) {
                        matched = true;
                        emit(Some(r));
                    }
                }
            }
            if !matched && region_mode == Mode::Left {
                emit(None);
            }
        }
        let groups: Vec<Group> = acc
            .into_iter()
            .map(|(territory, (cnt, sum, min, max))| Group {
                key: vec![territory.as_value().clone()],
                measures: vec![
                    Value::Int64(cnt),
                    if min.is_some() { Value::Int64(sum) } else { Value::Null },
                    min.map_or(Value::Null, Value::Int64),
                    max.map_or(Value::Null, Value::Int64),
                ],
            })
            .collect();
        order_groups(groups, (1, 4), order, None, 1024).unwrap().groups
    }

    #[test]
    fn multiway_chain_batch_deltas_match_snapshot_across_retractions_duplicates_and_reverse_lookups() {
        let matching = TuplePredicate::Compare {
            left: col(0, "cents"),
            op: Compare::Ge,
            right: Operand::Value(Value::Int64(10)),
        };
        let order = [GroupOrder { term: GroupTerm::Measure(1), descending: true }];
        for (c_mode, r_mode) in [(Mode::Inner, Mode::Inner), (Mode::Left, Mode::Left), (Mode::Left, Mode::Inner)] {
            let spec = RelationSpec {
                steps: vec![
                    JoinStepSpec {
                        mode: c_mode,
                        keys: vec![JoinKeyPair::column(0, "customer", "number")],
                        key_mode: JoinKeyMode::Standard,
                        require_present: None,
                        on_predicate: None,
                        non_equi: false,
                    },
                    JoinStepSpec {
                        mode: r_mode,
                        keys: vec![JoinKeyPair::column(1, "region", "code")],
                        key_mode: JoinKeyMode::Standard,
                        require_present: None,
                        on_predicate: None,
                        non_equi: false,
                    },
                ],
                matching: matching.clone(),
                group_by: vec![col_expr(2, "territory")],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::Sum(col_expr(0, "cents")),
                    RelationMeasure::Min(col_expr(0, "cents")),
                    RelationMeasure::Max(col_expr(0, "cents")),
                ],
                empty_global: false,
                group_limit: 1024,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            };
            let mut maintained = MaintainedRelation::new(spec).unwrap();

            // Cut 1: seed with duplicate keys, null keys, and unmatched partners.
            let mut orders = vec![
                row(&[("id", text("o1")), ("customer", text("c1")), ("cents", Value::Int64(50))]),
                row(&[("id", text("o2")), ("customer", text("c1")), ("cents", Value::Int64(50))]),
                row(&[("id", text("o3")), ("customer", text("c2")), ("cents", Value::Int64(20))]),
                row(&[("id", text("o4")), ("customer", Value::Null), ("cents", Value::Int64(30))]),
                row(&[("id", text("o5")), ("customer", text("c1")), ("cents", Value::Int64(5))]),
            ];
            let mut customers = vec![
                row(&[("id", text("k1")), ("number", text("c1")), ("region", text("r1"))]),
                row(&[("id", text("k2")), ("number", text("c1")), ("region", text("r1"))]),
                row(&[("id", text("k3")), ("number", text("c2")), ("region", text("r2"))]),
                row(&[("id", text("k4")), ("number", text("c9")), ("region", text("r1"))]),
            ];
            let mut regions = vec![
                row(&[("id", text("g1")), ("code", text("r1")), ("territory", text("eu"))]),
                row(&[("id", text("g2")), ("code", text("r2")), ("territory", text("us"))]),
            ];

            let mut seed = RelationBatch::new();
            for r in &orders { seed.change(0, r.clone(), 1).unwrap(); }
            for r in &customers { seed.change(1, r.clone(), 1).unwrap(); }
            for r in &regions { seed.change(2, r.clone(), 1).unwrap(); }
            applied(maintained.apply_batch(seed));
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );

            // Cut 2: simultaneous 3-table batch exercising ΔL ⋈ ΔR once across all three sides.
            let mut b2 = RelationBatch::new();
            b2.delete(0, [orders.remove(0)]).unwrap();
            let o6 = row(&[("id", text("o6")), ("customer", text("c9")), ("cents", Value::Int64(100))]);
            b2.change(0, o6.clone(), 1).unwrap();
            orders.push(o6);

            b2.delete(1, [customers.remove(1)]).unwrap();
            let old_r2 = regions[1].clone();
            let new_r2 = row(&[("id", text("g2")), ("code", text("r2")), ("territory", text("amer"))]);
            b2.put(2, [old_r2], new_r2.clone()).unwrap();
            regions[1] = new_r2;

            let deltas = applied(maintained.apply_batch(b2));
            assert_eq!(maintained.checked_retained_bytes(), maintained.measure_retained_bytes());
            assert!(!deltas.is_empty());
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );

            // Cut 3: partner count drops 1 -> 0 for c2, then 0 -> 1 on Cut 4.
            let mut b3 = RelationBatch::new();
            let k3 = customers.remove(1);
            b3.delete(1, [k3.clone()]).unwrap();
            applied(maintained.apply_batch(b3));
            assert_eq!(maintained.checked_retained_bytes(), maintained.measure_retained_bytes());
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );

            let mut b4 = RelationBatch::new();
            b4.change(1, k3.clone(), 1).unwrap();
            customers.push(k3);
            applied(maintained.apply_batch(b4));
            assert_eq!(maintained.checked_retained_bytes(), maintained.measure_retained_bytes());
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );
        }
    }

    /// Whatever rows came and went before, a view writes a number as a query over the rows of now does.
    #[test]
    fn a_number_is_shown_in_a_form_that_depends_on_the_rows_alone() {
        use crate::{query::equijoin::{Column, ComputedMeasure, JoinReduction, Side as EqSide}, workspace::Workspace};

        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let forms = [decimal(500, 2), Value::Int64(5), decimal(50, 1), decimal(500, 2)];
        let rows: Vec<JoinedRow> = forms.iter().enumerate()
            .map(|(id, value)| row(&[("id", Value::Int64(i64::try_from(id).unwrap())), ("x", value.clone())])).collect();
        let fresh = |held: &[usize]| {
            let x = || ScalarExpr::Column(Column { side: EqSide::Left, name: "x".into() });
            let measures = vec![ComputedMeasure::Min(x()), ComputedMeasure::Max(x()), ComputedMeasure::CountDistinct(x())];
            let mut reduction = JoinReduction::new_expr(Mode::Left, vec![x()], measures, 4).unwrap();
            let left: Vec<&JoinedRow> = held.iter().map(|at| &rows[*at]).collect();
            let mut workspace = Workspace::default();
            reduction.run(&left, &[], 0, true, &mut workspace).unwrap();
            reduction.finish_releasing(&mut workspace)
        };
        let mut live = MaintainedRelation::new(RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "x")],
            measures: vec![
                RelationMeasure::Min(col_expr(0, "x")), RelationMeasure::Max(col_expr(0, "x")),
                RelationMeasure::CountDistinct(col_expr(0, "x")),
            ],
            empty_global: false,
            group_limit: 4,
            distinct_limit: 4,
            max_bytes: OPERATOR_STATE_BYTES,
        }).unwrap();
        let mut held: Vec<usize> = Vec::new();
        let mut told: Vec<Group> = Vec::new();
        for (at, enters) in [
            (0, true), (1, true), (2, true), (1, false), (3, true), (0, false), (2, false), (1, true), (3, false),
        ] {
            let mut batch = RelationBatch::new();
            batch.change(0, rows[at].clone(), if enters { 1 } else { -1 }).unwrap();
            if enters { held.push(at) } else { held.retain(|other| *other != at) }
            for (group, weight) in applied(live.apply_batch(batch)) {
                if weight < 0 { assert_eq!(told.pop(), Some(group)) } else { told.push(group) }
            }
            let mut other_way = held.clone();
            other_way.reverse();
            assert_eq!(live.snapshot_groups().unwrap(), fresh(&held));
            assert_eq!(fresh(&held), fresh(&other_way));
            assert_eq!(told, fresh(&held));
            assert_eq!(live.checked_retained_bytes(), live.measure_retained_bytes());
        }
        assert_eq!(told, [Group { key: vec![Value::Int64(5)], measures: vec![Value::Int64(5), Value::Int64(5), Value::Int64(1)] }]);
    }

    #[test]
    fn an_extremum_shows_one_nan_whichever_row_came_first() {
        use crate::{query::{AggregateFold, LiveRows, Measure}, workspace::Workspace};

        let nan = |bits| row(&[("x", Value::Float64(F64(f64::from_bits(bits))))]);
        let rows = [nan(0x7ff8_0000_0000_0001), nan(0xfff8_0000_0000_0002)];
        let bits = |groups: Vec<Group>| -> Vec<u64> {
            groups[0].measures.iter().map(|measure| match measure {
                Value::Float64(value) => value.0.to_bits(),
                other => panic!("a float extremum, not {other:?}"),
            }).collect()
        };
        for order in [[0, 1], [1, 0]] {
            let measures = [Measure::Min("x".into()), Measure::Max("x".into())];
            let mut fold = AggregateFold::new(&[], &measures);
            let mut maintained = MaintainedRelation::new(RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![],
                measures: vec![RelationMeasure::Min(col_expr(0, "x")), RelationMeasure::Max(col_expr(0, "x"))],
                empty_global: false,
                group_limit: 1,
                distinct_limit: 4,
                max_bytes: OPERATOR_STATE_BYTES,
            }).unwrap();
            for at in order {
                fold.push_repeated(&rows[at], LiveRows::new(1).unwrap(), &mut Workspace::default()).unwrap();
                let mut batch = RelationBatch::new();
                batch.change(0, rows[at].clone(), 1).unwrap();
                applied(maintained.apply_batch(batch));
            }
            assert_eq!(bits(fold.finish()), [f64::NAN.to_bits(); 2]);
            assert_eq!(bits(maintained.snapshot_groups().unwrap()), [f64::NAN.to_bits(); 2]);
        }
    }

    #[test]
    fn hot_join_key_refuses_weighted_fanout_without_serving_a_partial_group() {
        let mut relation = MaintainedRelation::new(RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Inner,
                keys: vec![JoinKeyPair::column(0, "k", "k")],
                key_mode: JoinKeyMode::Standard,
                require_present: None,
                on_predicate: None,
                non_equi: false,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 1,
            distinct_limit: 1,
            max_bytes: 64 * 1024,
        }).unwrap();
        let mut seed = RelationBatch::new();
        seed.change(0, row(&[("k", text("hot"))]), 4096).unwrap();
        applied(relation.apply_batch(seed));
        assert_eq!(relation.checked_retained_bytes(), relation.measure_retained_bytes());
        let mut change = RelationBatch::new();
        change.change(1, row(&[("k", text("hot"))]), 1).unwrap();
        assert_eq!(relation.apply_batch(change), BatchAnswer::Failed(Refusal::Fanout));
        assert_eq!(relation.snapshot_groups(), Err(Refusal::Poisoned));
        assert_eq!(relation.checked_retained_bytes(), relation.measure_retained_bytes());
    }

    #[test]
    fn semi_and_anti_joins_stay_silent_when_partner_count_drops_from_two_to_one() {
        for mode in [Mode::Semi, Mode::Anti] {
            let spec = RelationSpec {
                steps: vec![JoinStepSpec {
                    mode,
                    keys: vec![JoinKeyPair::column(0, "number", "number")],
                    key_mode: JoinKeyMode::Standard,
                    require_present: None,
                    on_predicate: None,
                    non_equi: false,
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "status")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 16,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            };
            let mut rel = MaintainedRelation::new(spec).unwrap();
            let mut seed = RelationBatch::new();
            seed.change(0, row(&[("id", text("o1")), ("number", text("A-1")), ("status", text("open"))]), 1).unwrap();
            seed.change(1, row(&[("id", text("a1")), ("number", text("A-1"))]), 1).unwrap();
            seed.change(1, row(&[("id", text("a2")), ("number", text("A-1"))]), 1).unwrap();
            applied(rel.apply_batch(seed));

            let mut drop_one = RelationBatch::new();
            drop_one.delete(1, [row(&[("id", text("a1")), ("number", text("A-1"))])]).unwrap();
            assert!(applied(rel.apply_batch(drop_one)).is_empty());

            let mut drop_last = RelationBatch::new();
            drop_last.delete(1, [row(&[("id", text("a2")), ("number", text("A-1"))])]).unwrap();
            assert!(!applied(rel.apply_batch(drop_last)).is_empty());
        }
    }

    #[test]
    fn composite_null_safe_keys_honor_require_present_and_prevent_key_collisions() {
        // Test 1: Flattened `a LEFT JOIN (b LEFT JOIN_exact c)` sets `require_present: Some(1)`
        // so absent `b` does NOT match `c(null, null)`, while present `b(1, null)` matches `c(1, null)`.
        let spec_guarded = RelationSpec {
            steps: vec![
                JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![JoinKeyPair::column(0, "b_id", "id")],
                    key_mode: JoinKeyMode::Standard,
                    require_present: None,
                    on_predicate: None,
                    non_equi: false,
                },
                JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![
                        JoinKeyPair::column(1, "k1", "k1"),
                        JoinKeyPair::column(1, "k2", "k2"),
                    ],
                    key_mode: JoinKeyMode::NullSafe,
                    require_present: Some(1),
                    on_predicate: None,
                    non_equi: false,
                },
            ],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "id"), col_expr(2, "tag")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec_guarded.clone()).unwrap();
        let mut seed = RelationBatch::new();
        seed.change(0, row(&[("id", text("a1")), ("b_id", text("b1"))]), 1).unwrap();
        seed.change(0, row(&[("id", text("a2")), ("b_id", text("missing"))]), 1).unwrap();
        seed.change(0, row(&[("id", text("a3")), ("b_id", text("b3"))]), 1).unwrap();
        seed.change(1, row(&[("id", text("b1")), ("k1", Value::Int64(1)), ("k2", Value::Null)]), 1).unwrap();
        // Composite key boundary non-collision: ("ab", "c") != ("a", "bc").
        seed.change(1, row(&[("id", text("b3")), ("k1", text("ab")), ("k2", text("c"))]), 1).unwrap();
        seed.change(2, row(&[("k1", Value::Int64(1)), ("k2", Value::Null), ("tag", text("matched_null"))]), 1).unwrap();
        seed.change(2, row(&[("k1", Value::Null), ("k2", Value::Null), ("tag", text("both_null"))]), 1).unwrap();
        seed.change(2, row(&[("k1", text("a")), ("k2", text("bc")), ("tag", text("wrong_split"))]), 1).unwrap();
        applied(rel.apply_batch(seed.clone()));

        assert_eq!(rel.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a1"), text("matched_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a2"), Value::Null], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a3"), Value::Null], measures: vec![Value::Int64(1)] },
        ]);

        // Test 2: Unguarded `(a LEFT JOIN b) LEFT JOIN_exact c` (`require_present: None`)
        // evaluates absent `b`'s columns as Null and matches `c(null, null)` identically to `Tuples::keys_by`.
        let mut spec_unguarded = spec_guarded;
        spec_unguarded.steps[1].require_present = None;
        let mut rel_unguarded = MaintainedRelation::new(spec_unguarded).unwrap();
        applied(rel_unguarded.apply_batch(seed));
        assert_eq!(rel_unguarded.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a1"), text("matched_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a2"), text("both_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a3"), Value::Null], measures: vec![Value::Int64(1)] },
        ]);
    }

    #[test]
    fn computed_dimensions_measures_and_three_valued_expr_predicates_match_snapshot() {
        // `not(null)` and `not(null > 10)` are both unknown, and an unknown predicate keeps no row.
        let not_flag = ScalarExpr::Apply {
            op: ScalarOp::Not,
            args: vec![col_expr(0, "flag")],
        };
        let not_gt = ScalarExpr::Apply {
            op: ScalarOp::Not,
            args: vec![ScalarExpr::Apply {
                op: ScalarOp::Gt,
                args: vec![col_expr(0, "score"), ScalarExpr::Literal(Value::Int64(10))],
            }],
        };
        let bucket_dim = ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: ScalarExpr::Apply {
                    op: ScalarOp::Ge,
                    args: vec![col_expr(0, "qty"), ScalarExpr::Literal(Value::Int64(5))],
                },
                value: ScalarExpr::Literal(text("bulk")),
            }],
            otherwise: Box::new(ScalarExpr::Literal(text("small"))),
        };
        let line_total = ScalarExpr::Apply {
            op: ScalarOp::Multiply,
            args: vec![col_expr(0, "price"), col_expr(0, "qty")],
        };
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![
                TuplePredicate::Expr(not_flag),
                TuplePredicate::Expr(not_gt),
            ]),
            group_by: vec![bucket_dim],
            measures: vec![
                RelationMeasure::Count,
                RelationMeasure::Sum(line_total),
                RelationMeasure::DecimalSum { expr: col_expr(0, "fee"), scale: 2 },
                RelationMeasure::Min(col_expr(0, "fee")),
            ],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let mut seed = RelationBatch::new();
        // Kept: not(false) and not(10 > 10) are true.
        let r1 = row(&[
            ("id", text("1")), ("flag", Value::Bool(false)), ("score", Value::Int64(10)),
            ("price", Value::Int64(10)), ("qty", Value::Int64(6)),
            ("fee", Value::Decimal { scale: 2, unscaled: 125 }),
        ]);
        // Dropped: not(null) is unknown.
        let r2 = row(&[
            ("id", text("2")), ("flag", Value::Null), ("score", Value::Int64(1)),
            ("price", Value::Int64(10)), ("qty", Value::Int64(6)),
            ("fee", Value::Decimal { scale: 2, unscaled: 999 }),
        ]);
        // Kept: flag=false, score=5 -> not(5 > 10)=true; bulk bucket.
        let r3 = row(&[
            ("id", text("3")), ("flag", Value::Bool(false)), ("score", Value::Int64(5)),
            ("price", Value::Int64(4)), ("qty", Value::Int64(5)),
            ("fee", Value::Decimal { scale: 2, unscaled: 50 }),
        ]);
        seed.change(0, r1.clone(), 1).unwrap();
        seed.change(0, r2, 1).unwrap();
        seed.change(0, r3.clone(), 1).unwrap();
        // Dropped: not(null > 10) is unknown.
        seed.change(0, row(&[
            ("id", text("4")), ("flag", Value::Bool(false)), ("score", Value::Null),
            ("price", Value::Int64(10)), ("qty", Value::Int64(6)),
            ("fee", Value::Decimal { scale: 2, unscaled: 999 }),
        ]), 1).unwrap();
        applied(rel.apply_batch(seed));
        assert_eq!(rel.snapshot_groups().unwrap(), vec![Group {
            key: vec![text("bulk")],
            measures: vec![
                Value::Int64(2),
                Value::Int64(80),
                Value::Decimal { scale: 2, unscaled: 175 },
                Value::Decimal { scale: 2, unscaled: 50 },
            ],
        }]);

        // Retract r3 -> min(fee) MUST recompute to 125, sum(line_total) -> 60, decimal sum -> 125.
        let mut del = RelationBatch::new();
        del.delete(0, [r3]).unwrap();
        applied(rel.apply_batch(del));
        assert_eq!(rel.snapshot_groups().unwrap(), vec![Group {
            key: vec![text("bulk")],
            measures: vec![
                Value::Int64(1),
                Value::Int64(60),
                Value::Decimal { scale: 2, unscaled: 125 },
                Value::Decimal { scale: 2, unscaled: 125 },
            ],
        }]);
    }

    #[test]
    fn nested_intermediates_union_all_and_counted_multiplicity_propagate_deltas_to_root() {
        // Nested plan:
        //   base_input = UnionAll [
        //       Query(orders_a GROUP BY acct, count() AS copies, counted=true, extend={src:"a"}),
        //       Query(orders_b GROUP BY acct, count() AS copies, counted=true, extend={src:"b"}),
        //   ]
        //   JOIN right_input = Query(payments GROUP BY acct, sum(cents) AS paid)
        //     ON base.acct = right.acct (Left join)
        //   ROOT: GROUP BY src, count(), sum(paid)
        let leaf_node = |source_id: usize, spec: RelationSpec| RelationNodeSpec {
            spec,
            inputs: vec![RelationInputSpec::Leaf { source_id }],
        };
        let branch_a = IntermediateSpec::Query {
            node: Box::new(leaf_node(0, RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "acct")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 32,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            })),
            dimension_names: vec!["acct".into()],
            measure_names: vec!["copies".into()],
            counted: true,
            extend: BTreeMap::from([("src".into(), text("a"))]),
            max_rows: 100,
        };
        let branch_b = IntermediateSpec::Query {
            node: Box::new(leaf_node(1, RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "acct")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 32,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            })),
            dimension_names: vec!["acct".into()],
            measure_names: vec!["copies".into()],
            counted: true,
            extend: BTreeMap::from([("src".into(), text("b"))]),
            max_rows: 100,
        };
        let base_union = IntermediateSpec::UnionAll {
            branches: vec![branch_a, branch_b],
            max_rows: 200,
        };
        let right_payments = IntermediateSpec::Query {
            node: Box::new(leaf_node(2, RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "acct")],
                measures: vec![RelationMeasure::Sum(col_expr(0, "cents"))],
                empty_global: false,
                group_limit: 32,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            })),
            dimension_names: vec!["acct".into()],
            measure_names: vec!["paid".into()],
            counted: false,
            extend: BTreeMap::new(),
            max_rows: 100,
        };
        let root_spec = RelationNodeSpec {
            spec: RelationSpec {
                steps: vec![JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![JoinKeyPair::column(0, "acct", "acct")],
                    key_mode: JoinKeyMode::Standard,
                    require_present: None,
                    on_predicate: None,
                    non_equi: false,
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "src")],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::Sum(col_expr(1, "paid")),
                ],
                empty_global: false,
                group_limit: 32,
                distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                max_bytes: OPERATOR_STATE_BYTES,
            },
            inputs: vec![
                RelationInputSpec::Intermediate(base_union),
                RelationInputSpec::Intermediate(right_payments),
            ],
        };
        let mut tree = MaintainedTree::new(root_spec, OPERATOR_STATE_BYTES, &|_, _| Some(ColumnType::Utf8)).unwrap();

        // Seed: 2 duplicate orders_a for "c1" (copies=2), 1 orders_b for "c1", 2 payments for "c1" (30+20=50).
        let mut seed = RelationBatch::new();
        let a1 = row(&[("id", text("a1")), ("acct", text("c1"))]);
        let a2 = row(&[("id", text("a2")), ("acct", text("c1"))]);
        let b1 = row(&[("id", text("b1")), ("acct", text("c1"))]);
        let p1 = row(&[("id", text("p1")), ("acct", text("c1")), ("cents", Value::Int64(30))]);
        let p2 = row(&[("id", text("p2")), ("acct", text("c1")), ("cents", Value::Int64(20))]);
        seed.change(0, a1.clone(), 1).unwrap();
        seed.change(0, a2.clone(), 1).unwrap();
        seed.change(1, b1, 1).unwrap();
        seed.change(2, p1.clone(), 1).unwrap();
        seed.change(2, p2.clone(), 1).unwrap();
        applied(tree.apply_batch(seed));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a")], measures: vec![Value::Int64(2), Value::Int64(100)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(50)] },
        ]);

        // Simultaneous update: delete 1 of 2 duplicate orders_a (copies 2->1) AND add payment +10 (paid 50->60)!
        let mut step = RelationBatch::new();
        step.delete(0, [a1]).unwrap();
        let p3 = row(&[("id", text("p3")), ("acct", text("c1")), ("cents", Value::Int64(10))]);
        step.change(2, p3, 1).unwrap();
        applied(tree.apply_batch(step));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a")], measures: vec![Value::Int64(1), Value::Int64(60)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(60)] },
        ]);

        // Delete last orders_a row -> "a" group disappears completely while "b" stays live!
        let mut del_last = RelationBatch::new();
        del_last.delete(0, [a2]).unwrap();
        applied(tree.apply_batch(del_last));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(60)] },
        ]);
    }

    #[test]
    fn memory_and_group_bounds_poison_atomically_without_exposing_partial_state() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "k")],
            measures: vec![RelationMeasure::Sum(col_expr(0, "v"))],
            empty_global: false,
            group_limit: 1,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let mut b = RelationBatch::new();
        b.change(0, row(&[("k", text("a")), ("v", Value::Float64(F64(1.5)))]), 1).unwrap();
        b.change(0, row(&[("k", text("b")), ("v", Value::Float64(F64(2.5)))]), 1).unwrap();
        assert_eq!(rel.apply_batch(b), BatchAnswer::Failed(Refusal::GroupBound));
        assert!(rel.is_poisoned());
        assert_eq!(rel.snapshot_groups(), Err(Refusal::Poisoned));

        let tight = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "k")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: 32,
        };
        let mut tight_rel = MaintainedRelation::new(tight).unwrap();
        let mut b2 = RelationBatch::new();
        b2.change(0, row(&[("k", text("long-key-exceeding-32-bytes-budget"))]), 1).unwrap();
        assert_eq!(tight_rel.apply_batch(b2), BatchAnswer::Failed(Refusal::MemoryBound));
        assert!(tight_rel.is_poisoned());
    }

    fn joined_on(left: ScalarExpr<TupleColumn>, second: &str, key_mode: JoinKeyMode) -> RelationSpec {
        RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Inner,
                keys: vec![
                    JoinKeyPair { left, right: ScalarExpr::Column("a".into()) },
                    JoinKeyPair::column(0, second, "b"),
                ],
                key_mode,
                require_present: None,
                on_predicate: None,
                non_equi: false,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        }
    }

    #[test]
    fn a_live_join_and_a_fresh_one_agree_on_a_key_that_fails() {
        use crate::{query::{equijoin::KeyEquality, join_chain::Tuples}, workspace::Workspace};

        // `n + 1` fails where `n` is the greatest integer.
        let failing = || ScalarExpr::Apply {
            op: ScalarOp::Add,
            args: vec![col_expr(0, "n"), ScalarExpr::Literal(Value::Int64(1))],
        };
        let values = [Value::Null, Value::Int64(1), Value::Int64(i64::MAX)];
        for (mode, equality) in [
            (JoinKeyMode::Standard, KeyEquality::Standard),
            (JoinKeyMode::NullSafe, KeyEquality::Exact),
        ] {
            for (n, m) in values.iter().flat_map(|n| values.iter().map(move |m| (n, m))) {
                for failure_first in [true, false] {
                    let left = row(&[("n", n.clone()), ("m", m.clone())]);
                    let mut spec = joined_on(failing(), "m", mode);
                    let mut exprs = [failing(), col_expr(0, "m")];
                    if !failure_first {
                        spec.steps[0].keys.reverse();
                        exprs.reverse();
                    }
                    let mut live = MaintainedRelation::new(spec).unwrap();
                    let mut batch = RelationBatch::new();
                    batch.change(0, left.clone(), 1).unwrap();
                    let live_fails = live.apply_batch(batch).is_failed();

                    let budget = &mut Workspace::default();
                    let fresh = Tuples::base(vec![left], budget).unwrap().keys_by(&exprs, equality, None, budget);
                    assert_eq!(live_fails, fresh.is_err(), "{n:?} {m:?} {mode:?} {failure_first}");
                    // No row stands on the other side. NULL wins under standard equality alone.
                    let fails = *n == Value::Int64(i64::MAX) && (*m != Value::Null || mode == JoinKeyMode::NullSafe);
                    assert_eq!(live_fails, fails, "{n:?} {m:?} {mode:?} {failure_first}");
                }
            }
        }
    }

    #[test]
    fn a_view_on_a_key_type_without_an_order_is_refused_when_it_is_defined() {
        let leaf = |source_id| RelationInputSpec::Leaf { source_id };
        let types = |source: usize, name: &str| match (source, name) {
            (0, "tags") => Some(ColumnType::List(Box::new(ColumnType::Utf8))),
            (1, "b") => Some(ColumnType::Point),
            _ => Some(ColumnType::Utf8),
        };
        let define = |spec, inputs| {
            MaintainedTree::new(RelationNodeSpec { spec, inputs }, OPERATOR_STATE_BYTES, &types).err()
        };
        let on = |left: &str| joined_on(col_expr(0, left), "m", JoinKeyMode::Standard);
        let Some(Undefined::Key(key)) = define(on("tags"), vec![leaf(0), leaf(2)]) else { panic!("a list is a key") };
        assert_eq!((key.column.as_str(), key.kind), ("tags", "list"));
        let Some(Undefined::Key(key)) = define(on("name"), vec![leaf(0), leaf(1)]) else { panic!("a point is a key") };
        assert_eq!((key.column.as_str(), key.kind), ("b", "point"));
        let nameless = RelationNodeSpec { spec: on("name"), inputs: vec![leaf(0), leaf(1)] };
        let Err(Undefined::Key(key)) = MaintainedTree::new(nameless, OPERATOR_STATE_BYTES, &|_, _| None) else {
            panic!("a key without a type is taken in silence")
        };
        assert_eq!((key.column.as_str(), key.kind), ("name", "value of a type that is not known"));
        assert!(define(on("name"), vec![leaf(0), leaf(2)]).is_some_and(|refused| refused == Refusal::InvalidPlan.into()),
            "the sources have a gap, and the keys stand");

        // The type goes through an intermediate that groups by the column.
        let grouped = RelationInputSpec::Intermediate(IntermediateSpec::Query {
            node: Box::new(RelationNodeSpec {
                spec: RelationSpec { steps: vec![], group_by: vec![col_expr(0, "tags")], ..on("name") },
                inputs: vec![leaf(0)],
            }),
            dimension_names: vec!["renamed".into()],
            measure_names: vec!["cnt".into()],
            counted: false,
            extend: BTreeMap::new(),
            max_rows: 16,
        });
        let Some(Undefined::Key(key)) = define(on("renamed"), vec![grouped, leaf(1)]) else { panic!("a list is a key") };
        assert_eq!((key.column.as_str(), key.kind), ("renamed", "list"));
    }

    #[test]
    fn a_query_and_a_view_refuse_the_extremum_of_a_struct_and_group_by_it() {
        use crate::{query::equijoin::{Column, ComputedMeasure, JoinReduction, Side}, workspace::Workspace};

        let shown = |n| Value::Struct([("n".to_string(), Value::Int64(n))].into());
        let rows = [row(&[("s", shown(1))]), row(&[("s", shown(2))]), row(&[("s", shown(1))])];
        let define = |group_by, measures, ty: Option<ColumnType>| {
            let spec = RelationSpec { steps: vec![], group_by, measures, ..joined_on(col_expr(0, "s"), "m", JoinKeyMode::Standard) };
            let node = RelationNodeSpec { spec, inputs: vec![RelationInputSpec::Leaf { source_id: 0 }] };
            MaintainedTree::new(node, OPERATOR_STATE_BYTES, &|_, _| ty.clone())
        };
        let list = ColumnType::List(Box::new(ColumnType::Utf8));
        for measure in [RelationMeasure::Min(col_expr(0, "s")), RelationMeasure::Max(col_expr(0, "s"))] {
            let Err(Undefined::Measure(refused)) = define(vec![], vec![measure.clone()], Some(list.clone())) else {
                panic!("a list has an extremum")
            };
            assert_eq!((refused.column.as_str(), refused.kind), ("s", "list"));
            assert!(define(vec![], vec![measure.clone()], None).is_ok(), "the values say it where nobody names the type");
            let spec = RelationSpec { steps: vec![], group_by: vec![], measures: vec![measure], ..joined_on(col_expr(0, "s"), "m", JoinKeyMode::Standard) };
            let mut live = MaintainedRelation::new(spec).unwrap();
            let mut batch = RelationBatch::new();
            batch.change(0, rows[0].clone(), 1).unwrap();
            assert!(live.apply_batch(batch).is_failed());
        }
        let column = || ScalarExpr::Column(Column { side: Side::Left, name: "s".into() });
        for measure in [ComputedMeasure::Min(column()), ComputedMeasure::Max(column())] {
            let mut fresh = JoinReduction::new_expr(Mode::Left, vec![], vec![measure], 4).unwrap();
            let refused = fresh.fold_pair(&rows[0], None, &mut Workspace::default()).unwrap_err().to_string();
            assert!(refused.contains("a struct has no order"), "{refused}");
        }
        let mut fresh = JoinReduction::new_expr(Mode::Left, vec![column()], vec![ComputedMeasure::Count], 4).unwrap();
        for row in &rows { fresh.fold_pair(row, None, &mut Workspace::default()).unwrap(); }
        assert_eq!(fresh.groups(), 2);
        assert!(define(vec![col_expr(0, "s")], vec![RelationMeasure::Count], Some(list)).is_ok());
    }

    #[test]
    fn tier2_probed_key_scope_refuses_untracked_left_key_before_emitting_wrong_delta() {
        let spec = RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Left,
                keys: vec![JoinKeyPair::column(0, "customer", "number")],
                key_mode: JoinKeyMode::Standard,
                require_present: None,
                on_predicate: None,
                non_equi: false,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(1, "region")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let known = BTreeSet::from([JoinKey::new(vec![text("c1")]).unwrap()]);
        rel.set_partner_scope(0, PartnerScope::ProbedKeys(known)).unwrap();

        let mut seed = RelationBatch::new();
        seed.change(0, row(&[("id", text("o1")), ("customer", text("c1"))]), 1).unwrap();
        seed.change(1, row(&[("number", text("c1")), ("region", text("eu"))]), 1).unwrap();
        applied(rel.apply_batch(seed));

        let mut untracked = RelationBatch::new();
        untracked.change(0, row(&[("id", text("o2")), ("customer", text("c2"))]), 1).unwrap();
        assert_eq!(rel.apply_batch(untracked), BatchAnswer::Failed(Refusal::KeyOutOfScope));
        assert!(rel.is_poisoned());
        assert_eq!(rel.snapshot_groups(), Err(Refusal::Poisoned));
    }

    #[test]
    fn empty_global_group_is_present_before_first_batch_and_propagates_through_nested_intermediate() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![],
            measures: vec![RelationMeasure::Count, RelationMeasure::Sum(col_expr(0, "amount"))],
            empty_global: true,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec.clone()).unwrap();
        let expected_empty = vec![Group {
            key: vec![],
            measures: vec![Value::Int64(0), Value::Null],
        }];
        assert_eq!(rel.group_count(), 1);
        assert_eq!(rel.snapshot_groups().unwrap(), expected_empty);
        assert_eq!(rel.page(&[], None, 10).unwrap().groups, expected_empty);

        let mut insert = RelationBatch::new();
        insert.change(0, row(&[("id", text("o1")), ("amount", Value::Int64(42))]), 1).unwrap();
        let deltas = applied(rel.apply_batch(insert));
        assert_eq!(deltas.len(), 2);
        assert_eq!(
            rel.snapshot_groups().unwrap(),
            vec![Group { key: vec![], measures: vec![Value::Int64(1), Value::Int64(42)] }]
        );

        let mut remove = RelationBatch::new();
        remove.delete(0, [row(&[("id", text("o1")), ("amount", Value::Int64(42))])]).unwrap();
        applied(rel.apply_batch(remove));
        assert_eq!(rel.snapshot_groups().unwrap(), expected_empty);

        // Nested global intermediate feeding a root query sees { cnt: 0 } even on empty seed!
        let nested = MaintainedTree::new(
            RelationNodeSpec {
                spec: RelationSpec {
                    steps: vec![],
                    matching: TuplePredicate::All(vec![]),
                    group_by: vec![col_expr(0, "cnt")],
                    measures: vec![RelationMeasure::Count],
                    empty_global: false,
                    group_limit: 16,
                    distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
                    max_bytes: OPERATOR_STATE_BYTES,
                },
                inputs: vec![RelationInputSpec::Intermediate(IntermediateSpec::Query {
                    node: Box::new(RelationNodeSpec {
                        spec,
                        inputs: vec![RelationInputSpec::Leaf { source_id: 0 }],
                    }),
                    dimension_names: vec![],
                    measure_names: vec!["cnt".into(), "total".into()],
                    counted: false,
                    extend: BTreeMap::new(),
                    max_rows: 16,
                })],
            },
            OPERATOR_STATE_BYTES,
            &|_, _| Some(ColumnType::Utf8),
        )
        .unwrap();
        assert_eq!(
            nested.snapshot_groups().unwrap(),
            vec![Group { key: vec![Value::Int64(0)], measures: vec![Value::Int64(1)] }]
        );
    }

    #[test]
    fn snapshot_groups_bytes_matches_cloned_group_bytes_and_finish_enforces_budget_before_alloc() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "team")],
            measures: vec![RelationMeasure::Count, RelationMeasure::Max(col_expr(0, "label"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut tree = MaintainedTree::from_flat(spec).unwrap();
        let mut batch = RelationBatch::new();
        batch.change(0, row(&[("team", text("alpha")), ("label", text(&"x".repeat(512)))]), 1).unwrap();
        batch.change(0, row(&[("team", text("beta")), ("label", text(&"y".repeat(256)))]), 1).unwrap();
        applied(tree.apply_batch(batch));

        let exact_pre_clone = tree.snapshot_groups_bytes().unwrap();
        let cloned = tree.snapshot_groups().unwrap();
        let exact_cloned: u64 = cloned.iter().map(crate::query::group_page::group_bytes).sum();
        assert_eq!(exact_pre_clone, exact_cloned);
        assert!(exact_pre_clone < tree.retained_bytes());

        // Tight max_bytes refuses inside finish_with_budget before publishing oversized groups.
        let mut tight = MaintainedRelation::new(RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "team")],
            measures: vec![RelationMeasure::Max(col_expr(0, "label"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: MAX_MAINTAINED_DISTINCT_VALUES,
            max_bytes: 1024,
        }).unwrap();
        let mut huge_batch = RelationBatch::new();
        huge_batch.change(0, row(&[("team", text("g1")), ("label", text(&"z".repeat(4096)))]), 1).unwrap();
        assert_eq!(tight.apply_batch(huge_batch), BatchAnswer::Failed(Refusal::MemoryBound));
        assert!(tight.is_poisoned());
        assert_eq!(tight.snapshot_groups_bytes(), Err(Refusal::Poisoned));
    }

    #[test]
    fn count_non_null_and_count_distinct_track_duplicates_retractions_moves_nulls_and_cross_scale_decimals() {
        use crate::query::{
            equijoin::{Column, ComputedMeasure, JoinReduction, Side as EqSide},
            group_page::checked_group_bytes,
        };
        use crate::workspace::Workspace;

        let tag_expr = col_expr(0, "tag");
        let price_expr = col_expr(0, "price");
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "grp")],
            measures: vec![
                RelationMeasure::Count,
                RelationMeasure::CountField(tag_expr.clone()),
                RelationMeasure::CountDistinct(tag_expr),
                RelationMeasure::CountDistinct(price_expr.clone()),
                RelationMeasure::Sum(price_expr.clone()),
                RelationMeasure::Average(price_expr),
            ],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();

        let snapshot_oracle = |rows: &[JoinedRow]| -> Vec<Group> {
            let eq_col = |name: &str| ScalarExpr::Column(Column { side: EqSide::Left, name: name.to_owned() });
            let mut red = JoinReduction::new_expr(
                Mode::Left,
                vec![eq_col("grp")],
                vec![
                    ComputedMeasure::Count,
                    ComputedMeasure::CountNonNull(eq_col("tag")),
                    ComputedMeasure::CountDistinct(eq_col("tag")),
                    ComputedMeasure::CountDistinct(eq_col("price")),
                ],
                16,
            )
            .unwrap();
            let refs: Vec<&JoinedRow> = rows.iter().collect();
            let mut ws = Workspace::default();
            red.run(&refs, &[], 0, true, &mut ws).unwrap();
            red.finish_releasing(&mut ws)
        };

        let assert_matches = |rel: &MaintainedRelation, rows: &[JoinedRow]| {
            let live = rel.snapshot_groups().unwrap();
            let expected = snapshot_oracle(rows);
            assert_eq!(live.len(), expected.len());
            for (got, want) in live.iter().zip(&expected) {
                assert_eq!(got.key, want.key);
                assert_eq!(&got.measures[..4], want.measures.as_slice());
            }
            assert_eq!(rel.checked_retained_bytes(), rel.measure_retained_bytes());
            let expected_bytes: u64 = live.iter().map(|g| checked_group_bytes(g).unwrap()).sum();
            assert_eq!(rel.snapshot_groups_bytes().unwrap(), expected_bytes);
        };

        // Cut 1: duplicates, nulls, and cross-scale decimals (12.5 vs 12.50) in same group & key.
        let r1 = row(&[
            ("id", text("1")), ("grp", Value::Decimal { scale: 1, unscaled: 125 }),
            ("tag", text("alpha")), ("price", Value::Decimal { scale: 1, unscaled: 125 }),
        ]);
        let r2 = row(&[
            ("id", text("2")), ("grp", Value::Decimal { scale: 2, unscaled: 1250 }),
            ("tag", text("alpha")), ("price", Value::Decimal { scale: 2, unscaled: 1250 }),
        ]);
        let r3 = row(&[
            ("id", text("3")), ("grp", Value::Decimal { scale: 1, unscaled: 125 }),
            ("tag", Value::Null), ("price", Value::Decimal { scale: 2, unscaled: 25 }),
        ]);
        let mut live_rows = vec![r1.clone(), r2.clone(), r3.clone()];
        let mut b1 = RelationBatch::new();
        for r in &live_rows { b1.change(0, r.clone(), 1).unwrap(); }
        applied(rel.apply_batch(b1));
        assert_matches(&rel, &live_rows);
        let snap1 = rel.snapshot_groups().unwrap();
        assert_eq!(snap1.len(), 1);
        assert_eq!(snap1[0].measures[0], Value::Int64(3)); // count(*)
        assert_eq!(snap1[0].measures[1], Value::Int64(2)); // count(tag)
        assert_eq!(snap1[0].measures[2], Value::Int64(1)); // count(distinct tag)
        assert_eq!(snap1[0].measures[3], Value::Int64(2)); // count(distinct price): {12.5 == 12.50, 0.25}
        assert_eq!(snap1[0].measures[4], Value::Decimal { scale: 2, unscaled: 2525 }); // 12.5 + 12.50 + 0.25 = 25.25
        assert_eq!(rel.distinct_entries(), 3); // 1 distinct tag + 2 distinct prices

        // Cut 2: retract one duplicate (r1); distinct tag stays 1, distinct price stays 2!
        let mut b2 = RelationBatch::new();
        b2.delete(0, [r1.clone()]).unwrap();
        live_rows.retain(|r| r != &r1);
        applied(rel.apply_batch(b2));
        assert_matches(&rel, &live_rows);
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures[2], Value::Int64(1));
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures[3], Value::Int64(2));

        // Cut 3: retract r2 (last non-null tag) & update r3 price 0.25 -> null (null <-> value);
        // group remains alive via r3 with count(*)=1, count(tag)=0, count_distinct(tag)=0, sum=Null, avg=Null.
        let r3_null = row(&[
            ("id", text("3")), ("grp", Value::Decimal { scale: 1, unscaled: 125 }),
            ("tag", Value::Null), ("price", Value::Null),
        ]);
        let mut b3 = RelationBatch::new();
        b3.delete(0, [r2.clone()]).unwrap();
        b3.put(0, [r3.clone()], r3_null.clone()).unwrap();
        live_rows = vec![r3_null.clone()];
        applied(rel.apply_batch(b3));
        assert_matches(&rel, &live_rows);
        let snap3 = rel.snapshot_groups().unwrap();
        assert_eq!(snap3[0].measures, vec![
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(0),
            Value::Int64(0),
            Value::Null,
            Value::Null,
        ]);
        assert_eq!(rel.distinct_entries(), 0);

        // Cut 4: group move + value restoration (null -> value) + scale contraction check.
        let r4 = row(&[
            ("id", text("3")), ("grp", Value::Decimal { scale: 1, unscaled: 200 }),
            ("tag", text("beta")), ("price", Value::Decimal { scale: 1, unscaled: 15 }),
        ]);
        let r5 = row(&[
            ("id", text("4")), ("grp", Value::Decimal { scale: 1, unscaled: 200 }),
            ("tag", text("gamma")), ("price", Value::Decimal { scale: 2, unscaled: 25 }),
        ]);
        let mut b4 = RelationBatch::new();
        b4.put(0, [r3_null], r4.clone()).unwrap();
        b4.change(0, r5.clone(), 1).unwrap();
        live_rows = vec![r4.clone(), r5.clone()];
        applied(rel.apply_batch(b4));
        assert_matches(&rel, &live_rows);
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures[4], Value::Decimal { scale: 2, unscaled: 175 });

        // Retract r5 (scale 2) -> decimal sum contracts cleanly back to scale 1 (1.5), matching fresh seed!
        let mut b5 = RelationBatch::new();
        b5.delete(0, [r5]).unwrap();
        live_rows = vec![r4];
        applied(rel.apply_batch(b5));
        assert_matches(&rel, &live_rows);
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures[4], Value::Decimal { scale: 1, unscaled: 15 });
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures[5], Value::Float64(F64(1.5)));
    }

    #[test]
    fn empty_global_emit_vs_omit_matches_join_reduction_across_empty_insert_retract() {
        use crate::query::equijoin::{Column, ComputedMeasure, JoinReduction, Side as EqSide};
        use crate::workspace::Workspace;

        for empty_global in [true, false] {
            let spec = RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::CountField(col_expr(0, "v")),
                    RelationMeasure::CountDistinct(col_expr(0, "v")),
                    RelationMeasure::Sum(col_expr(0, "v")),
                ],
                empty_global,
                group_limit: 16,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            };
            let mut rel = MaintainedRelation::new(spec).unwrap();
            let snapshot = |rows: &[JoinedRow]| {
                let v = ScalarExpr::Column(Column { side: EqSide::Left, name: "v".into() });
                let mut red = JoinReduction::new_expr(
                    Mode::Left,
                    vec![],
                    vec![
                        ComputedMeasure::Count,
                        ComputedMeasure::CountNonNull(v.clone()),
                        ComputedMeasure::CountDistinct(v.clone()),
                        ComputedMeasure::Sum(v),
                    ],
                    16,
                )
                .unwrap();
                if !empty_global {
                    red = red.omit_empty_global();
                }
                let refs: Vec<&JoinedRow> = rows.iter().collect();
                let mut ws = Workspace::default();
                red.run(&refs, &[], 0, true, &mut ws).unwrap();
                red.finish_releasing(&mut ws)
            };

            assert_eq!(rel.snapshot_groups().unwrap(), snapshot(&[]));

            let r1 = row(&[("id", text("1")), ("v", Value::Int64(10))]);
            let mut ins = RelationBatch::new();
            ins.change(0, r1.clone(), 1).unwrap();
            applied(rel.apply_batch(ins));
            assert_eq!(rel.snapshot_groups().unwrap(), snapshot(&[r1.clone()]));

            let mut del = RelationBatch::new();
            del.delete(0, [r1]).unwrap();
            applied(rel.apply_batch(del));
            assert_eq!(rel.snapshot_groups().unwrap(), snapshot(&[]));
        }
    }

    #[test]
    fn a_maintained_distinct_count_keeps_the_two_zeros_and_takes_every_nan_as_one() {
        let mut rel = MaintainedRelation::new(RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![],
            measures: vec![RelationMeasure::CountDistinct(col_expr(0, "v"))],
            empty_global: true,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        }).unwrap();
        let float = |id: &str, value: f64| row(&[("id", text(id)), ("v", Value::Float64(F64(value)))]);
        let mut all = RelationBatch::new();
        for (id, value) in [("1", 0.0), ("2", -0.0), ("3", f64::NAN), ("4", -f64::NAN)] {
            all.change(0, float(id, value), 1).unwrap();
        }
        applied(rel.apply_batch(all));
        assert_eq!(rel.snapshot_groups().unwrap()[0].measures, vec![Value::Int64(3)]);
        for (id, value, left) in [("1", 0.0, 2), ("2", -0.0, 1)] {
            let mut gone = RelationBatch::new();
            gone.delete(0, [float(id, value)]).unwrap();
            applied(rel.apply_batch(gone));
            assert_eq!(rel.snapshot_groups().unwrap()[0].measures, vec![Value::Int64(left)]);
        }
    }

    #[test]
    fn outer_joins_with_on_predicate_right_expr_and_non_equi_match_snapshot_for_distinct_and_non_null() {
        // 1. Left / Semi / Anti with `on_predicate` referencing right column and computed `right_expr`.
        let on_pred = TuplePredicate::Compare {
            left: col(1, "score"),
            op: Compare::Ge,
            right: Operand::Column(col(0, "min_score")),
        };
        for mode in [Mode::Inner, Mode::Left, Mode::Semi, Mode::Anti] {
            let measures = if matches!(mode, Mode::Inner | Mode::Left) {
                vec![
                    RelationMeasure::Count,
                    RelationMeasure::CountField(col_expr(1, "tag")),
                    RelationMeasure::CountDistinct(col_expr(1, "tag")),
                ]
            } else {
                vec![
                    RelationMeasure::Count,
                    RelationMeasure::CountField(col_expr(0, "label")),
                    RelationMeasure::CountDistinct(col_expr(0, "label")),
                ]
            };
            let spec = RelationSpec {
                steps: vec![JoinStepSpec {
                    mode,
                    keys: vec![JoinKeyPair::expr(
                        col_expr(0, "k"),
                        ScalarExpr::Apply {
                            op: ScalarOp::Add,
                            args: vec![ScalarExpr::Column("rk".into()), ScalarExpr::Literal(Value::Int64(1))],
                        },
                    )],
                    key_mode: JoinKeyMode::Standard,
                    require_present: None,
                    on_predicate: Some(on_pred.clone()),
                    non_equi: false,
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "grp")],
                measures,
                empty_global: false,
                group_limit: 16,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            };
            let mut rel = MaintainedRelation::new(spec).unwrap();
            // Tier-2 ProbedKeys must refuse when on_predicate or right_expr is present.
            assert_eq!(
                rel.set_partner_scope(0, PartnerScope::ProbedKeys(BTreeSet::new())),
                Err(Refusal::InvalidPlan),
            );

            let l1 = row(&[("id", text("l1")), ("grp", text("g1")), ("k", Value::Int64(10)), ("min_score", Value::Int64(50)), ("label", text("L1"))]);
            let r_low = row(&[("id", text("r1")), ("rk", Value::Int64(9)), ("score", Value::Int64(20)), ("tag", text("low"))]);
            let r_hi1 = row(&[("id", text("r2")), ("rk", Value::Int64(9)), ("score", Value::Int64(60)), ("tag", text("hi"))]);
            let r_hi2 = row(&[("id", text("r3")), ("rk", Value::Int64(9)), ("score", Value::Int64(80)), ("tag", text("hi"))]);

            // Seed with only non-matching r_low -> Left/Anti emit unmatched; Inner/Semi emit nothing!
            let mut b1 = RelationBatch::new();
            b1.change(0, l1.clone(), 1).unwrap();
            b1.change(1, r_low.clone(), 1).unwrap();
            applied(rel.apply_batch(b1));
            match mode {
                Mode::Inner | Mode::Semi => assert!(rel.snapshot_groups().unwrap().is_empty()),
                Mode::Left => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(0), Value::Int64(0)] },
                ]),
                Mode::Anti => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(1), Value::Int64(1)] },
                ]),
            }

            // Insert r_hi1 (0 -> 1 match) AND r_hi2 (1 -> 2 matches with duplicate tag "hi").
            let mut b2 = RelationBatch::new();
            b2.change(1, r_hi1.clone(), 1).unwrap();
            b2.change(1, r_hi2.clone(), 1).unwrap();
            applied(rel.apply_batch(b2));
            match mode {
                Mode::Inner | Mode::Left => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(2), Value::Int64(2), Value::Int64(1)] },
                ]),
                Mode::Semi => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(1), Value::Int64(1)] },
                ]),
                Mode::Anti => assert!(rel.snapshot_groups().unwrap().is_empty()),
            }

            // Retract r_hi1 (2 -> 1 match): Semi/Anti silent, Inner/Left count 2 -> 1, distinct stays 1!
            let mut b3 = RelationBatch::new();
            b3.delete(1, [r_hi1]).unwrap();
            let d3 = applied(rel.apply_batch(b3));
            if matches!(mode, Mode::Semi | Mode::Anti) {
                assert!(d3.is_empty());
            } else {
                assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(1), Value::Int64(1)] },
                ]);
            }

            // Retract r_hi2 (1 -> 0 match): Left/Anti return to unmatched, Inner/Semi drop to empty!
            let mut b4 = RelationBatch::new();
            b4.delete(1, [r_hi2]).unwrap();
            applied(rel.apply_batch(b4));
            match mode {
                Mode::Inner | Mode::Semi => assert!(rel.snapshot_groups().unwrap().is_empty()),
                Mode::Left => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(0), Value::Int64(0)] },
                ]),
                Mode::Anti => assert_eq!(rel.snapshot_groups().unwrap(), vec![
                    Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(1), Value::Int64(1)] },
                ]),
            }
        }

        // 2. Bounded non-equi Left join (`left.threshold < right.val`) with CountNonNull + CountDistinct.
        let non_equi_spec = RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Left,
                keys: vec![],
                key_mode: JoinKeyMode::Standard,
                require_present: None,
                on_predicate: Some(TuplePredicate::Compare {
                    left: col(0, "threshold"),
                    op: Compare::Lt,
                    right: Operand::Column(col(1, "val")),
                }),
                non_equi: true,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "id")],
            measures: vec![
                RelationMeasure::Count,
                RelationMeasure::CountField(col_expr(1, "bucket")),
                RelationMeasure::CountDistinct(col_expr(1, "bucket")),
            ],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut ne = MaintainedRelation::new(non_equi_spec).unwrap();
        let mut s = RelationBatch::new();
        s.change(0, row(&[("id", text("a")), ("threshold", Value::Int64(10))]), 1).unwrap();
        s.change(0, row(&[("id", text("b")), ("threshold", Value::Int64(100))]), 1).unwrap();
        let x1 = row(&[("id", text("x1")), ("val", Value::Int64(20)), ("bucket", text("mid"))]);
        let x2 = row(&[("id", text("x2")), ("val", Value::Int64(30)), ("bucket", text("mid"))]);
        s.change(1, x1.clone(), 1).unwrap();
        s.change(1, x2, 1).unwrap();
        applied(ne.apply_batch(s));
        assert_eq!(ne.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a")], measures: vec![Value::Int64(2), Value::Int64(2), Value::Int64(1)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(0), Value::Int64(0)] },
        ]);
    }

    #[test]
    fn root_publish_overflow_recovers_atomically_and_preserves_sibling_groups_while_intermediate_overflow_poisons() {
        // 1. Root MaintainedTree overflow: refuses snapshot_groups & snapshot_groups_bytes (never stale!),
        // does NOT poison, keeps sibling group updates in `touched`, and recovers on later retraction.
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "g")],
            measures: vec![RelationMeasure::Count, RelationMeasure::Sum(col_expr(0, "n"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut tree = MaintainedTree::from_flat(spec).unwrap();
        let r_g1_base = row(&[("id", text("1")), ("g", text("g1")), ("n", Value::Int64(10))]);
        let mut b1 = RelationBatch::new();
        b1.change(0, r_g1_base.clone(), 1).unwrap();
        applied(tree.apply_batch(b1));

        // Commit 2: push g1 past i64::MAX AND insert sibling g2 in the same commit!
        let r_g1_big = row(&[("id", text("2")), ("g", text("g1")), ("n", Value::Int64(i64::MAX))]);
        let r_g2 = row(&[("id", text("3")), ("g", text("g2")), ("n", Value::Int64(7))]);
        let mut b2 = RelationBatch::new();
        b2.change(0, r_g1_big.clone(), 1).unwrap();
        b2.change(0, r_g2, 1).unwrap();
        assert_eq!(tree.apply_batch(b2), BatchAnswer::Held);
        assert!(!tree.is_poisoned());
        assert_eq!(tree.snapshot_groups(), Err(Refusal::Overflow));
        assert_eq!(tree.snapshot_groups_bytes(), Err(Refusal::Overflow));

        // No-op commit while overflow is pending still reports Overflow without poisoning.
        assert_eq!(tree.apply_batch(RelationBatch::new()), BatchAnswer::Held);
        assert!(!tree.is_poisoned());

        // Commit 3: retract r_g1_big -> g1 recovers to 10 AND sibling g2 (previously pending!) publishes!
        let mut b3 = RelationBatch::new();
        b3.delete(0, [r_g1_big]).unwrap();
        let recovered = tree.apply_batch(b3);
        assert!(!tree.is_poisoned());
        assert_eq!(recovered, BatchAnswer::Restored(vec![
            (Group { key: vec![text("g2")], measures: vec![Value::Int64(1), Value::Int64(7)] }, 1),
        ]));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("g1")], measures: vec![Value::Int64(1), Value::Int64(10)] },
            Group { key: vec![text("g2")], measures: vec![Value::Int64(1), Value::Int64(7)] },
        ]);

        // An overflow that is taken back leaves the published groups as they were, so the deltas are empty.
        let settled = tree.snapshot_groups().unwrap();
        for (weight, answer) in [(1, BatchAnswer::Held), (-1, BatchAnswer::Restored(vec![]))] {
            let mut batch = RelationBatch::new();
            batch.change(0, row(&[("id", text("4")), ("g", text("g1")), ("n", Value::Int64(i64::MAX))]), weight).unwrap();
            assert_eq!(tree.apply_batch(batch), answer);
        }
        assert_eq!(tree.snapshot_groups().unwrap(), settled);

        // 2. Child intermediate overflow MUST poison MaintainedTree (cannot keep parent in sync).
        let child_spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "g")],
            measures: vec![RelationMeasure::Sum(col_expr(0, "n"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let nested_root = RelationNodeSpec {
            spec: RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "g")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 16,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            },
            inputs: vec![RelationInputSpec::Intermediate(IntermediateSpec::Query {
                node: Box::new(RelationNodeSpec {
                    spec: child_spec,
                    inputs: vec![RelationInputSpec::Leaf { source_id: 0 }],
                }),
                dimension_names: vec!["g".into()],
                measure_names: vec!["s".into()],
                counted: false,
                extend: BTreeMap::new(),
                max_rows: 16,
            })],
        };
        let mut nested_tree = MaintainedTree::new(nested_root, OPERATOR_STATE_BYTES, &|_, _| Some(ColumnType::Utf8)).unwrap();
        let mut ov = RelationBatch::new();
        ov.change(0, row(&[("id", text("1")), ("g", text("g1")), ("n", Value::Int64(i64::MAX))]), 1).unwrap();
        ov.change(0, row(&[("id", text("2")), ("g", text("g1")), ("n", Value::Int64(1))]), 1).unwrap();
        assert_eq!(nested_tree.apply_batch(ov), BatchAnswer::Failed(Refusal::Overflow));
        assert!(nested_tree.is_poisoned());
        assert_eq!(nested_tree.snapshot_groups(), Err(Refusal::Poisoned));
    }

    #[test]
    fn distinct_limit_and_byte_bounds_allow_in_place_replacement_and_refuse_before_allocating() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "g")],
            measures: vec![RelationMeasure::CountDistinct(col_expr(0, "tag"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 2,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let r_a = row(&[("id", text("1")), ("g", text("g1")), ("tag", text("z_old"))]);
        let r_b = row(&[("id", text("2")), ("g", text("g1")), ("tag", text("m_keep"))]);
        let mut b1 = RelationBatch::new();
        b1.change(0, r_a.clone(), 1).unwrap();
        b1.change(0, r_b, 1).unwrap();
        applied(rel.apply_batch(b1));
        assert_eq!(rel.distinct_entries(), 2);

        // Replacing "z_old" with "a_new" (even though "a_new" sorts BEFORE "z_old"!)
        // succeeds at distinct_limit == 2 because retractions run before insertions.
        let r_c = row(&[("id", text("1")), ("g", text("g1")), ("tag", text("a_new"))]);
        let mut b2 = RelationBatch::new();
        b2.put(0, [r_a], r_c).unwrap();
        applied(rel.apply_batch(b2));
        assert_eq!(rel.distinct_entries(), 2);

        // Adding a 3rd distinct value refuses DistinctBound and poisons cleanly.
        let mut b3 = RelationBatch::new();
        b3.change(0, row(&[("id", text("3")), ("g", text("g1")), ("tag", text("third"))]), 1).unwrap();
        assert_eq!(rel.apply_batch(b3), BatchAnswer::Failed(Refusal::DistinctBound));
        assert!(rel.is_poisoned());

        // Byte bound refuses large distinct entry before admitting it.
        let byte_spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "g")],
            measures: vec![RelationMeasure::CountDistinct(col_expr(0, "tag"))],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: 1024,
        };
        let mut byte_rel = MaintainedRelation::new(byte_spec).unwrap();
        let mut big = RelationBatch::new();
        big.change(0, row(&[("id", text("1")), ("g", text("g1")), ("tag", text(&"x".repeat(2048)))]), 1).unwrap();
        assert_eq!(byte_rel.apply_batch(big), BatchAnswer::Failed(Refusal::MemoryBound));
        assert!(byte_rel.is_poisoned());
    }

    #[test]
    fn nested_counted_union_all_feeds_count_non_null_and_count_distinct_across_multiplicity_drops() {
        let leaf_node = |source_id: usize, spec: RelationSpec| RelationNodeSpec {
            spec,
            inputs: vec![RelationInputSpec::Leaf { source_id }],
        };
        let branch_a = IntermediateSpec::Query {
            node: Box::new(leaf_node(0, RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "tag")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 32,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            })),
            dimension_names: vec!["tag".into()],
            measure_names: vec!["copies".into()],
            counted: true,
            extend: BTreeMap::from([("bucket".into(), text("all"))]),
            max_rows: 100,
        };
        let branch_b = IntermediateSpec::Query {
            node: Box::new(leaf_node(1, RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "tag")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 32,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            })),
            dimension_names: vec!["tag".into()],
            measure_names: vec!["copies".into()],
            counted: true,
            extend: BTreeMap::from([("bucket".into(), text("all"))]),
            max_rows: 100,
        };
        let root_spec = RelationNodeSpec {
            spec: RelationSpec {
                steps: vec![],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "bucket")],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::CountField(col_expr(0, "tag")),
                    RelationMeasure::CountDistinct(col_expr(0, "tag")),
                ],
                empty_global: false,
                group_limit: 16,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            },
            inputs: vec![RelationInputSpec::Intermediate(IntermediateSpec::UnionAll {
                branches: vec![branch_a, branch_b],
                max_rows: 200,
            })],
        };
        let mut tree = MaintainedTree::new(root_spec, OPERATOR_STATE_BYTES, &|_, _| Some(ColumnType::Utf8)).unwrap();
        let a1 = row(&[("id", text("a1")), ("tag", text("red"))]);
        let a2 = row(&[("id", text("a2")), ("tag", text("red"))]);
        let b1 = row(&[("id", text("b1")), ("tag", Value::Null)]);
        let mut seed = RelationBatch::new();
        seed.change(0, a1.clone(), 1).unwrap();
        seed.change(0, a2.clone(), 1).unwrap();
        seed.change(1, b1.clone(), 1).unwrap();
        applied(tree.apply_batch(seed));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("all")], measures: vec![Value::Int64(3), Value::Int64(2), Value::Int64(1)] },
        ]);

        // Drop 1 of 2 "red" copies: Count 3->2, CountNonNull 2->1, CountDistinct stays 1!
        let mut drop1 = RelationBatch::new();
        drop1.delete(0, [a1]).unwrap();
        applied(tree.apply_batch(drop1));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("all")], measures: vec![Value::Int64(2), Value::Int64(1), Value::Int64(1)] },
        ]);

        // Drop last "red" copy: null row keeps group alive with Count=1, CountNonNull=0, CountDistinct=0!
        let mut drop2 = RelationBatch::new();
        drop2.delete(0, [a2]).unwrap();
        applied(tree.apply_batch(drop2));
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("all")], measures: vec![Value::Int64(1), Value::Int64(0), Value::Int64(0)] },
        ]);
        assert_eq!(tree.distinct_entries(), 0);
    }

    #[test]
    fn fallible_post_join_predicates_match_surviving_tuple_semantics_across_inserts_retracts_and_on() {
        use crate::query::tuple_expr::CheckedDecimalCast;

        let overflow_customer = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![col_expr(1, "points"), ScalarExpr::Literal(Value::Int64(1))],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        let order_active = TuplePredicate::Compare {
            left: col(0, "active"),
            op: Compare::Eq,
            right: Operand::Value(Value::Bool(true)),
        };
        let make_spec = |customer_mode: Mode,
                         customer_on: Option<TuplePredicate<TupleColumn>>,
                         matching: TuplePredicate<TupleColumn>| {
            RelationSpec {
                steps: vec![
                    JoinStepSpec {
                        mode: customer_mode,
                        keys: vec![JoinKeyPair::column(0, "customer", "customer")],
                        key_mode: JoinKeyMode::Standard,
                        require_present: None,
                        on_predicate: customer_on,
                        non_equi: false,
                    },
                    JoinStepSpec {
                        mode: Mode::Inner,
                        keys: vec![JoinKeyPair::column(0, "sku", "sku")],
                        key_mode: JoinKeyMode::Standard,
                        require_present: None,
                        on_predicate: None,
                        non_equi: false,
                    },
                ],
                matching,
                group_by: vec![col_expr(0, "customer")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 16,
                distinct_limit: 64,
                max_bytes: OPERATOR_STATE_BYTES,
            }
        };

        let o1 = row(&[
            ("id", text("o1")),
            ("customer", text("c1")),
            ("sku", text("s1")),
            ("active", Value::Bool(false)),
            ("limit", Value::Int64(i64::MAX)),
        ]);
        let c1_max = row(&[
            ("customer", text("c1")),
            ("points", Value::Int64(i64::MAX)),
            ("tier", text("risky")),
            ("raw_dec", Value::Decimal { scale: 3, unscaled: 12345 }),
        ]);
        let c1_safe = row(&[
            ("customer", text("c1")),
            ("points", Value::Int64(10)),
            ("tier", text("safe")),
            ("raw_dec", Value::Decimal { scale: 3, unscaled: 12345 }),
        ]);
        let i1 = row(&[("sku", text("s1"))]);

        // 1. Negative control -> retract -> re-insert -> positive control (P01-1 / P01-6).
        let mut rel = MaintainedRelation::new(make_spec(Mode::Inner, None, overflow_customer.clone())).unwrap();
        let mut b1 = RelationBatch::new();
        b1.change(0, o1.clone(), 1).unwrap();
        b1.change(1, c1_max.clone(), 1).unwrap();
        assert_eq!(applied(rel.apply_batch(b1)), vec![]);
        assert!(!rel.is_poisoned());
        let mut retract_o = RelationBatch::new();
        retract_o.delete(0, [o1.clone()]).unwrap();
        assert_eq!(applied(rel.apply_batch(retract_o)), vec![]);
        assert!(!rel.is_poisoned());
        let mut reinsert_o = RelationBatch::new();
        reinsert_o.change(0, o1.clone(), 1).unwrap();
        assert_eq!(applied(rel.apply_batch(reinsert_o)), vec![]);
        let mut add_item = RelationBatch::new();
        add_item.change(2, i1.clone(), 1).unwrap();
        assert_eq!(rel.apply_batch(add_item), BatchAnswer::Failed(Refusal::Overflow));
        assert!(rel.is_poisoned());

        // 2. Retract item then patch customer to i64::MAX stays live and unpoisoned (P01-6).
        let mut rel2 = MaintainedRelation::new(make_spec(Mode::Inner, None, overflow_customer.clone())).unwrap();
        let mut seed2 = RelationBatch::new();
        seed2.change(0, o1.clone(), 1).unwrap();
        seed2.change(1, c1_safe.clone(), 1).unwrap();
        seed2.change(2, i1.clone(), 1).unwrap();
        assert_eq!(
            applied(rel2.apply_batch(seed2)),
            vec![(Group { key: vec![text("c1")], measures: vec![Value::Int64(1)] }, 1)]
        );
        let mut del_item = RelationBatch::new();
        del_item.delete(2, [i1.clone()]).unwrap();
        assert_eq!(
            applied(rel2.apply_batch(del_item)),
            vec![(Group { key: vec![text("c1")], measures: vec![Value::Int64(1)] }, -1)]
        );
        let mut patch_max = RelationBatch::new();
        patch_max.put(1, [c1_safe.clone()], c1_max.clone()).unwrap();
        assert_eq!(applied(rel2.apply_batch(patch_max)), vec![]);
        assert!(!rel2.is_poisoned());
        assert_eq!(rel2.snapshot_groups().unwrap(), vec![]);

        // 3. Simultaneous atomic commit patching customer to i64::MAX AND deleting item cancels
        //    transient +1/-1 before fallible final-stage evaluation (no spurious overflow).
        let mut rel3 = MaintainedRelation::new(make_spec(Mode::Inner, None, overflow_customer.clone())).unwrap();
        let mut seed3 = RelationBatch::new();
        seed3.change(0, o1.clone(), 1).unwrap();
        seed3.change(1, c1_safe.clone(), 1).unwrap();
        seed3.change(2, i1.clone(), 1).unwrap();
        applied(rel3.apply_batch(seed3));
        let mut simultaneous = RelationBatch::new();
        simultaneous.put(1, [c1_safe.clone()], c1_max.clone()).unwrap();
        simultaneous.delete(2, [i1.clone()]).unwrap();
        assert_eq!(
            applied(rel3.apply_batch(simultaneous)),
            vec![(Group { key: vec![text("c1")], measures: vec![Value::Int64(1)] }, -1)]
        );
        assert!(!rel3.is_poisoned());
        assert_eq!(rel3.snapshot_groups().unwrap(), vec![]);

        // 4. A false conjunct lets the overflow of another one go, wherever it is written (P01-2).
        let mut earlier_false = MaintainedRelation::new(make_spec(
            Mode::Inner,
            None,
            TuplePredicate::All(vec![order_active.clone(), overflow_customer.clone()]),
        ))
        .unwrap();
        let mut all_three = RelationBatch::new();
        all_three.change(0, o1.clone(), 1).unwrap();
        all_three.change(1, c1_max.clone(), 1).unwrap();
        all_three.change(2, i1.clone(), 1).unwrap();
        assert_eq!(applied(earlier_false.apply_batch(all_three.clone())), vec![]);
        assert!(!earlier_false.is_poisoned());

        let mut later_false = MaintainedRelation::new(make_spec(
            Mode::Inner,
            None,
            TuplePredicate::All(vec![overflow_customer.clone(), order_active.clone()]),
        ))
        .unwrap();
        assert_eq!(applied(later_false.apply_batch(all_three.clone())), vec![]);
        assert!(!later_false.is_poisoned());

        // 5. Nested CASE + checked CastDecimal inexactness (P01-3).
        let nested_cast = TuplePredicate::Expr(ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: ScalarExpr::Apply {
                    op: ScalarOp::Eq,
                    args: vec![col_expr(1, "tier"), ScalarExpr::Literal(text("safe"))],
                },
                value: ScalarExpr::Literal(Value::Bool(true)),
            }],
            otherwise: Box::new(ScalarExpr::Apply {
                op: ScalarOp::Gt,
                args: vec![
                    ScalarExpr::CastDecimal {
                        value: Box::new(col_expr(1, "raw_dec")),
                        target: CheckedDecimalCast { precision: 10, scale: 2 },
                    },
                    ScalarExpr::Literal(Value::Decimal { scale: 2, unscaled: 0 }),
                ],
            }),
        });
        let mut cast_rel = MaintainedRelation::new(make_spec(Mode::Inner, None, nested_cast)).unwrap();
        let mut no_item = RelationBatch::new();
        no_item.change(0, o1.clone(), 1).unwrap();
        no_item.change(1, c1_max.clone(), 1).unwrap();
        assert_eq!(applied(cast_rel.apply_batch(no_item)), vec![]);
        let mut add_i1 = RelationBatch::new();
        add_i1.change(2, i1.clone(), 1).unwrap();
        assert_eq!(cast_rel.apply_batch(add_i1), BatchAnswer::Failed(Refusal::ScalarInexact));

        // 6. Left-join ON predicate runs at step 0 even without matching item; post-join
        //    matching over unmatched left null extension waits for surviving logical tuples (P01-4).
        let mut on_rel = MaintainedRelation::new(make_spec(
            Mode::Left,
            Some(overflow_customer.clone()),
            TuplePredicate::All(vec![]),
        ))
        .unwrap();
        let mut on_batch = RelationBatch::new();
        on_batch.change(0, o1.clone(), 1).unwrap();
        on_batch.change(1, c1_max.clone(), 1).unwrap();
        assert_eq!(on_rel.apply_batch(on_batch), BatchAnswer::Failed(Refusal::Overflow));

        let null_branch_overflow = TuplePredicate::Expr(ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: ScalarExpr::Apply { op: ScalarOp::IsNull, args: vec![col_expr(1, "points")] },
                value: ScalarExpr::Apply {
                    op: ScalarOp::Gt,
                    args: vec![
                        ScalarExpr::Apply {
                            op: ScalarOp::Add,
                            args: vec![col_expr(0, "limit"), ScalarExpr::Literal(Value::Int64(1))],
                        },
                        ScalarExpr::Literal(Value::Int64(0)),
                    ],
                },
            }],
            otherwise: Box::new(ScalarExpr::Literal(Value::Bool(false))),
        });
        let mut left_post = MaintainedRelation::new(make_spec(Mode::Left, None, null_branch_overflow)).unwrap();
        let mut only_order = RelationBatch::new();
        only_order.change(0, o1.clone(), 1).unwrap();
        assert_eq!(applied(left_post.apply_batch(only_order)), vec![]);
        let mut trigger_item = RelationBatch::new();
        trigger_item.change(2, i1.clone(), 1).unwrap();
        assert_eq!(left_post.apply_batch(trigger_item), BatchAnswer::Failed(Refusal::Overflow));

        // 7. Fallible computed left join key clamps safe post-join matching after step 0 (P01-5).
        let computed_key_spec = RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Inner,
                keys: vec![JoinKeyPair::expr(
                    ScalarExpr::Apply {
                        op: ScalarOp::Add,
                        args: vec![col_expr(0, "limit"), ScalarExpr::Literal(Value::Int64(1))],
                    },
                    ScalarExpr::Column("k".into()),
                )],
                key_mode: JoinKeyMode::Standard,
                require_present: None,
                on_predicate: None,
                non_equi: false,
            }],
            matching: order_active,
            group_by: vec![col_expr(0, "customer")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut computed_key_rel = MaintainedRelation::new(computed_key_spec).unwrap();
        let mut key_batch = RelationBatch::new();
        key_batch.change(0, o1.clone(), 1).unwrap();
        assert_eq!(computed_key_rel.apply_batch(key_batch), BatchAnswer::Failed(Refusal::Overflow));

        // 8. Zero-join fallible stage 0 consolidates cancelling +1/-1 in one commit before evaluation (F07-09).
        let zero_join_overflow = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![col_expr(0, "limit"), ScalarExpr::Literal(Value::Int64(1))],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        let zero_join_spec = RelationSpec {
            steps: vec![],
            matching: zero_join_overflow,
            group_by: vec![col_expr(0, "customer")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            distinct_limit: 64,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut zero_join_rel = MaintainedRelation::new(zero_join_spec).unwrap();
        let mut cancelled_batch = RelationBatch::new();
        cancelled_batch.change(0, o1.clone(), 1).unwrap();
        cancelled_batch.change(0, o1.clone(), -1).unwrap();
        assert_eq!(applied(zero_join_rel.apply_batch(cancelled_batch)), vec![]);
        assert!(!zero_join_rel.is_poisoned());
        assert_eq!(zero_join_rel.snapshot_groups().unwrap(), vec![]);
        // Positive control: surviving overflowing row on zero-join still refuses Overflow.
        let mut surviving_zero_join = RelationBatch::new();
        surviving_zero_join.change(0, o1, 1).unwrap();
        assert_eq!(zero_join_rel.apply_batch(surviving_zero_join), BatchAnswer::Failed(Refusal::Overflow));
        assert!(zero_join_rel.is_poisoned());
    }
}
