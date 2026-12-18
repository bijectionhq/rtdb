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

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use crate::{
    model::{MAX_DECIMAL_PRECISION, Value},
    query::{
        Group,
        equijoin::{JoinKey, JoinedRow, MAX_JOIN_KEYS, Mode},
        group_page::{GroupOrder, GroupPage, order_groups},
        join_chain::{MAX_RELATIONSHIPS, TupleColumn},
        tuple_expr::{ScalarError, ScalarExpr, compare_values},
        tuple_predicate::TuplePredicate,
    },
    workspace::fields_bytes,
};

use super::{Cell, DeltaJoin, Groups, Join, Reduction, Refusal, Side, consolidate_entry};

static NULL: Value = Value::Null;

/// Maximum nesting depth of maintained intermediate relations (`base_input` / `right_input`).
pub const MAX_MAINTAINED_INTERMEDIATE_DEPTH: usize = 4;

/// Maximum branches in one maintained `UnionAll` intermediate.
pub const MAX_MAINTAINED_UNION_BRANCHES: usize = 8;

/// Wrapper comparing [`Value`] under the relation IR's total order
/// ([`compare_values`]: numerical cross-scale decimals, binary64 float order,
/// null lowest) so `Min`/`Max` in [`Groups`] match `JoinReduction`.
#[derive(Clone, Debug)]
struct OrderedValue(Value);

impl PartialEq for OrderedValue {
    fn eq(&self, other: &Self) -> bool {
        compare_values(&self.0, &other.0).is_eq()
    }
}

impl Eq for OrderedValue {}

impl PartialOrd for OrderedValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedValue {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_values(&self.0, &other.0)
    }
}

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

/// One equality key pair connecting a left scalar expression over earlier
/// relations (`0..=step_idx`) to the newly joined relation's field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyPair {
    /// Expression evaluated over earlier relations (`0` is base; `n` is introduced by step `n - 1`).
    pub left: ScalarExpr<TupleColumn>,
    /// Field name read from the newly joined right relation (`step_idx + 1`).
    pub right_field: String,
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
            right_field: right_field.into(),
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
}

/// One grouped measure maintained over the joined tuple stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationMeasure {
    Count,
    CountField(ScalarExpr<TupleColumn>),
    /// Exact sum over Int64, Float64, or uniform-scale Decimal expressions.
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
/// `0..=MAX_RELATIONSHIPS` equality joins.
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
    /// Maximum retained and transient fanout bytes admitted.
    pub max_bytes: u64,
}

/// Consolidated per-relation (or per-leaf-source) Z-set deltas for one cut or commit batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelationBatch {
    relations: BTreeMap<usize, BTreeMap<JoinedRow, i64>>,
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
    }
}

/// Composed tuple across relations `0..=stage`. An unmatched partner of an
/// outer join (or a non-emitting semi/anti join) is `None`, keeping unmatched
/// partner absence distinct from a present row carrying an explicit `Value::Null`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ComposedTuple {
    relations: Vec<Option<JoinedRow>>,
}

impl ComposedTuple {
    fn base(row: JoinedRow) -> Self {
        Self { relations: vec![Some(row)] }
    }

    fn extend(&self, right: Option<&JoinedRow>, emits_right: bool) -> Self {
        let mut relations = Vec::with_capacity(self.relations.len() + 1);
        relations.extend(self.relations.iter().cloned());
        relations.push(if emits_right { right.cloned() } else { None });
        Self { relations }
    }

    fn value(&self, col: &TupleColumn) -> &Value {
        self.relations
            .get(col.relation)
            .and_then(Option::as_ref)
            .and_then(|row| row.get(&col.field))
            .unwrap_or(&NULL)
    }

    fn left_key(&self, step: &JoinStepSpec) -> Result<Option<JoinKey>, Refusal> {
        if let Some(req) = step.require_present
            && self.relations.get(req).and_then(Option::as_ref).is_none()
        {
            return Ok(None);
        }
        let mut values = Vec::with_capacity(step.keys.len());
        for pair in &step.keys {
            let value = pair
                .left
                .eval(&|col: &TupleColumn| self.value(col))
                .map_err(scalar_error_to_refusal)?;
            if step.key_mode == JoinKeyMode::Standard && value.is_null() {
                return Ok(None);
            }
            values.push(value);
        }
        JoinKey::new(values).map(Some).map_err(|_| Refusal::InvalidPlan)
    }
}

fn right_key(row: &JoinedRow, step: &JoinStepSpec) -> Result<Option<JoinKey>, Refusal> {
    let mut values = Vec::with_capacity(step.keys.len());
    for pair in &step.keys {
        let value = row.get(&pair.right_field).unwrap_or(&NULL);
        if step.key_mode == JoinKeyMode::Standard && value.is_null() {
            return Ok(None);
        }
        values.push(value.clone());
    }
    JoinKey::new(values).map(Some).map_err(|_| Refusal::InvalidPlan)
}

fn value_vec_bytes(values: &[Value]) -> u64 {
    values.iter().fold(std::mem::size_of::<Vec<Value>>() as u64, |acc, v| {
        acc.saturating_add(v.held_bytes() as u64)
    })
}

fn joined_row_bytes(row: &JoinedRow) -> u64 {
    (std::mem::size_of::<JoinedRow>() as u64).saturating_add(fields_bytes(row) as u64)
}

fn composed_tuple_bytes(tuple: &ComposedTuple) -> u64 {
    tuple.relations.iter().fold(std::mem::size_of::<ComposedTuple>() as u64, |acc, slot| {
        let slot_bytes = std::mem::size_of::<Option<JoinedRow>>() as u64;
        let row_bytes = slot.as_ref().map_or(0, |row| fields_bytes(row) as u64);
        acc.saturating_add(slot_bytes).saturating_add(row_bytes)
    })
}

fn delta_join_kind(mode: Mode) -> Join {
    match mode {
        Mode::Inner => Join::Inner,
        Mode::Left => Join::Left,
        Mode::Semi => Join::Semi,
        Mode::Anti => Join::Anti,
    }
}

fn stage_predicates(
    predicate: TuplePredicate<TupleColumn>,
    steps: &[JoinStepSpec],
) -> Result<Vec<TuplePredicate<TupleColumn>>, Refusal> {
    predicate.check().map_err(|_| Refusal::InvalidPlan)?;
    let mut staged: Vec<Vec<TuplePredicate<TupleColumn>>> = (0..=steps.len()).map(|_| Vec::new()).collect();
    for conjunct in predicate.conjuncts() {
        let mut stage = 0usize;
        for col in conjunct.columns() {
            validate_emitted_relation(col.relation, steps)?;
            stage = stage.max(col.relation);
        }
        staged[stage].push(conjunct);
    }
    Ok(staged.into_iter().map(TuplePredicate::All).collect())
}

fn validate_emitted_relation(relation: usize, steps: &[JoinStepSpec]) -> Result<(), Refusal> {
    if relation == 0 {
        return Ok(());
    }
    let step = steps.get(relation - 1).ok_or(Refusal::InvalidPlan)?;
    if !matches!(step.mode, Mode::Inner | Mode::Left) {
        return Err(Refusal::InvalidPlan);
    }
    Ok(())
}

fn cell_to_value(cell: &Cell<OrderedValue>) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Integer(n) => Value::Int64(*n),
        Cell::Float(f) => Value::Float64(*f),
        Cell::Decimal { scale, unscaled } => Value::Decimal { scale: *scale, unscaled: *unscaled },
        Cell::Ordered(v) => v.0.clone(),
    }
}

fn cell_value_held_bytes(cell: &Cell<OrderedValue>) -> Result<u64, Refusal> {
    let bytes = match cell {
        Cell::Null | Cell::Integer(_) | Cell::Float(_) | Cell::Decimal { .. } => {
            std::mem::size_of::<Value>()
        },
        Cell::Ordered(v) => v.0.held_bytes(),
    };
    u64::try_from(bytes).map_err(|_| Refusal::MemoryBound)
}

fn measure_cell(tuple: &ComposedTuple, measure: &RelationMeasure) -> Result<Cell<OrderedValue>, Refusal> {
    let read = |col: &TupleColumn| tuple.value(col);
    match measure {
        RelationMeasure::Count => Ok(Cell::Integer(1)),
        RelationMeasure::CountField(expr) => {
            let value = expr.eval(&read).map_err(scalar_error_to_refusal)?;
            if value.is_null() { Ok(Cell::Null) } else { Ok(Cell::Integer(1)) }
        },
        RelationMeasure::Sum(expr) => match expr.eval(&read).map_err(scalar_error_to_refusal)? {
            Value::Null => Ok(Cell::Null),
            Value::Int64(n) => Ok(Cell::Integer(n)),
            Value::Float64(f) => Ok(Cell::Float(f)),
            Value::Decimal { scale, unscaled } => Ok(Cell::Decimal { scale, unscaled }),
            _ => Err(Refusal::InvalidMeasure),
        },
        RelationMeasure::FloatSum(expr) => match expr.eval(&read).map_err(scalar_error_to_refusal)? {
            Value::Null => Ok(Cell::Null),
            Value::Float64(f) => Ok(Cell::Float(f)),
            _ => Err(Refusal::InvalidMeasure),
        },
        RelationMeasure::DecimalSum { expr, scale } => match expr.eval(&read).map_err(scalar_error_to_refusal)? {
            Value::Null => Ok(Cell::Null),
            Value::Decimal { scale: s, unscaled } if s <= *scale => Ok(Cell::Decimal { scale: s, unscaled }),
            _ => Err(Refusal::InvalidMeasure),
        },
        RelationMeasure::Average(expr) => match expr.eval(&read).map_err(scalar_error_to_refusal)? {
            Value::Null => Ok(Cell::Null),
            Value::Int64(n) => Ok(Cell::Integer(n)),
            Value::Float64(f) => Ok(Cell::Float(f)),
            _ => Err(Refusal::InvalidMeasure),
        },
        RelationMeasure::Min(expr) | RelationMeasure::Max(expr) => {
            let value = expr.eval(&read).map_err(scalar_error_to_refusal)?;
            if value.is_null() { Ok(Cell::Null) } else { Ok(Cell::Ordered(OrderedValue(value))) }
        },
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
    joins: Vec<DeltaJoin<JoinKey, ComposedTuple>>,
    partner_scopes: Vec<PartnerScope>,
    groups: Groups<Vec<Value>, OrderedValue>,
    poisoned: bool,
}

impl MaintainedRelation {
    pub fn new(spec: RelationSpec) -> Result<Self, Refusal> {
        if spec.steps.len() > MAX_RELATIONSHIPS || spec.measures.is_empty() || spec.group_limit == 0 {
            return Err(Refusal::InvalidPlan);
        }
        for (step_idx, step) in spec.steps.iter().enumerate() {
            if !(1..=MAX_JOIN_KEYS).contains(&step.keys.len()) {
                return Err(Refusal::InvalidPlan);
            }
            if let Some(req) = step.require_present {
                if req > step_idx {
                    return Err(Refusal::InvalidPlan);
                }
                validate_emitted_relation(req, &spec.steps)?;
            }
            for pair in &step.keys {
                pair.left.check().map_err(scalar_error_to_refusal)?;
                for col in pair.left.columns() {
                    if col.relation > step_idx {
                        return Err(Refusal::InvalidPlan);
                    }
                    validate_emitted_relation(col.relation, &spec.steps)?;
                }
            }
        }
        for expr in &spec.group_by {
            expr.check().map_err(scalar_error_to_refusal)?;
            for col in expr.columns() {
                validate_emitted_relation(col.relation, &spec.steps)?;
            }
        }
        for measure in &spec.measures {
            if let RelationMeasure::DecimalSum { scale, .. } = measure
                && *scale > MAX_DECIMAL_PRECISION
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
        let stages = stage_predicates(spec.matching.clone(), &spec.steps)?;
        let joins = spec.steps.iter().map(|step| DeltaJoin::new(delta_join_kind(step.mode))).collect();
        let partner_scopes = vec![PartnerScope::Complete; spec.steps.len()];
        let reductions = spec.measures.iter().map(RelationMeasure::reduction).collect();
        let mut groups = Groups::with_limit(reductions, spec.group_limit)?;
        if spec.group_by.is_empty() && spec.empty_global {
            groups.finish(Some(Vec::new()), |_, _, _| {})?;
        }
        Ok(Self { spec, stages, joins, partner_scopes, groups, poisoned: false })
    }

    /// Declare the seeded partner scope (`Complete` or `ProbedKeys`) for join `step`.
    pub fn set_partner_scope(&mut self, step: usize, scope: PartnerScope) -> Result<(), Refusal> {
        let slot = self.partner_scopes.get_mut(step).ok_or(Refusal::InvalidPlan)?;
        *slot = scope;
        Ok(())
    }

    pub fn partner_scope(&self, step: usize) -> Option<&PartnerScope> {
        self.partner_scopes.get(step)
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

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Number of distinct join keys currently indexed on `side` of join `step`.
    pub fn join_key_count(&self, step: usize, side: Side) -> Option<usize> {
        self.joins.get(step).map(|join| join.key_count(side))
    }

    /// Whether join `step` currently indexes `key` on `side`.
    pub fn has_join_key(&self, step: usize, side: Side, key: &[Value]) -> bool {
        let Ok(join_key) = JoinKey::new(key.to_vec()) else { return false };
        self.joins.get(step).and_then(|join| join.matches(side, &join_key)).is_some()
    }

    /// Number of distinct tuples/rows indexed under `key` on `side` of join `step`.
    pub fn partner_count(&self, step: usize, side: Side, key: &[Value]) -> usize {
        let Ok(join_key) = JoinKey::new(key.to_vec()) else { return 0 };
        self.joins
            .get(step)
            .and_then(|join| join.matches(side, &join_key))
            .map_or(0, BTreeMap::len)
    }

    /// Total retained state bytes across all join indexes, tracked partner
    /// scopes, and group accumulators.
    pub fn retained_bytes(&self) -> u64 {
        let mut bytes = std::mem::size_of_val(self) as u64;
        for join in &self.joins {
            bytes = bytes.saturating_add(join.retained_bytes(
                |key| key.held_bytes() as u64,
                composed_tuple_bytes,
            ));
        }
        for scope in &self.partner_scopes {
            if let PartnerScope::ProbedKeys(keys) = scope {
                for key in keys {
                    bytes = bytes.saturating_add(64).saturating_add(key.held_bytes() as u64);
                }
            }
        }
        bytes = bytes.saturating_add(self.groups.retained_bytes(
            |key| value_vec_bytes(key),
            |value| value.0.held_bytes() as u64,
        ));
        bytes
    }

    /// Apply one consolidated multi-relation delta batch and return the exact
    /// signed output group deltas `(Group, -1 | +1)`.
    ///
    /// On any refusal, the operator is poisoned so partial state cannot be read.
    pub fn apply_batch(&mut self, batch: RelationBatch) -> Result<Vec<(Group, i64)>, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        match self.apply_batch_inner(batch) {
            Ok(deltas) => Ok(deltas),
            Err(refusal) => {
                self.poisoned = true;
                Err(refusal)
            },
        }
    }

    fn apply_batch_inner(&mut self, mut batch: RelationBatch) -> Result<Vec<(Group, i64)>, Refusal> {
        let relation_count = self.relation_count();
        if batch.relations.keys().any(|&rel| rel >= relation_count) {
            return Err(Refusal::InvalidPlan);
        }

        // Stage 0: base relation 0 delta filtered by predicates naming only relation 0.
        let mut current_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
        let stage0 = &self.stages[0];
        if let Some(base_rows) = batch.relations.remove(&0) {
            for (row, weight) in base_rows {
                if weight == 0 {
                    continue;
                }
                let tuple = ComposedTuple::base(row);
                if stage0.is_trivial()
                    || stage0
                        .holds_checked(&|col: &TupleColumn| tuple.value(col))
                        .map_err(scalar_error_to_refusal)?
                {
                    consolidate_entry(&mut current_delta, tuple, weight)?;
                }
            }
        }

        // Stages 1..=steps.len(): propagate composed left deltas and relation `s + 1`
        // deltas through each bidirectional DeltaJoin and its staged TuplePredicate.
        for s in 0..self.spec.steps.len() {
            let right_rel = s + 1;
            let right_rows = batch.relations.remove(&right_rel).unwrap_or_default();
            if current_delta.is_empty() && right_rows.is_empty() {
                continue;
            }
            let retained = self.retained_bytes();
            let mut fanout_remaining = self.spec.max_bytes.checked_sub(retained).ok_or(Refusal::MemoryBound)?;
            let step = &self.spec.steps[s];
            let post_filter = &self.stages[s + 1];
            let emits_right = matches!(step.mode, Mode::Inner | Mode::Left);

            let mut left_items: Vec<(Option<JoinKey>, ComposedTuple, i64)> = Vec::with_capacity(current_delta.len());
            for (tuple, weight) in current_delta {
                let key = tuple.left_key(step)?;
                left_items.push((key, tuple, weight));
            }

            // Under Tier-2 partial right indexing (`PartnerScope::ProbedKeys`), reject any
            // incoming left key outside the tracked set BEFORE mutating join or group state
            // so a partial right index can never emit a false unmatched/missing-match delta.
            if let PartnerScope::ProbedKeys(known) = &self.partner_scopes[s] {
                for (key, _, weight) in &left_items {
                    if *weight != 0 && let Some(key) = key && !known.contains(key) {
                        return Err(Refusal::KeyOutOfScope);
                    }
                }
            }

            // Wrap each right row in a 1-slot ComposedTuple so DeltaJoin<JoinKey, ComposedTuple>
            // holds both sides symmetrically without extra type plumbing.
            let mut right_items: Vec<(Option<JoinKey>, ComposedTuple, i64)> = Vec::with_capacity(right_rows.len());
            for (row, weight) in right_rows {
                if weight == 0 {
                    continue;
                }
                let key = right_key(&row, step)?;
                right_items.push((key, ComposedTuple::base(row), weight));
            }

            let mut next_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
            self.joins[s].apply_batch(left_items, right_items, |left, right, weight| {
                let left_tuple = left.expect("Every emitted join tuple has a left prefix");
                let right_row = right.and_then(|wrapped| wrapped.relations.first().and_then(Option::as_ref));
                let next_tuple = left_tuple.extend(right_row, emits_right);
                if !post_filter.is_trivial()
                    && !post_filter
                        .holds_checked(&|col: &TupleColumn| next_tuple.value(col))
                        .map_err(scalar_error_to_refusal)?
                {
                    return Ok(());
                }
                let entry_cost = composed_tuple_bytes(&next_tuple)
                    .checked_add(72)
                    .and_then(|bytes| bytes.checked_mul(weight.unsigned_abs().max(1)))
                    .ok_or(Refusal::MemoryBound)?;
                fanout_remaining = fanout_remaining.checked_sub(entry_cost).ok_or(Refusal::Fanout)?;
                consolidate_entry(&mut next_delta, next_tuple, weight)?;
                Ok(())
            })?;
            current_delta = next_delta;
        }

        // Feed surviving joined tuple deltas into exact Groups accumulators.
        let mut cells = Vec::with_capacity(self.spec.measures.len());
        for (tuple, weight) in current_delta {
            if weight == 0 {
                continue;
            }
            let key: Vec<Value> = self
                .spec
                .group_by
                .iter()
                .map(|expr| {
                    expr.eval(&|col: &TupleColumn| tuple.value(col))
                        .map_err(scalar_error_to_refusal)
                })
                .collect::<Result<_, _>>()?;
            cells.clear();
            for measure in &self.spec.measures {
                cells.push(measure_cell(&tuple, measure)?);
            }
            self.groups.change(key, &cells, weight)?;
        }

        let global = (self.spec.group_by.is_empty() && self.spec.empty_global).then(Vec::new);
        let retained_before_finish = self.retained_bytes();
        let mut group_deltas = Vec::new();
        self.groups.finish_within_budget(
            global,
            self.spec.max_bytes,
            retained_before_finish,
            |key| value_vec_bytes(key),
            |value| value.0.held_bytes() as u64,
            |key, cells, weight| {
                group_deltas.push((
                    Group {
                        key: key.clone(),
                        measures: cells.iter().map(cell_to_value).collect(),
                    },
                    weight,
                ));
            },
        )?;

        if self.retained_bytes() > self.spec.max_bytes {
            return Err(Refusal::MemoryBound);
        }
        Ok(group_deltas)
    }

    /// Exact checked byte size of [`Self::snapshot_groups`] (`sum(group_bytes(g))`)
    /// computed directly from live published groups WITHOUT cloning any rows or groups.
    pub fn snapshot_groups_bytes(&self) -> Result<u64, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        let group_header = u64::try_from(std::mem::size_of::<Group>()).map_err(|_| Refusal::MemoryBound)?;
        let mut total = 0u64;
        for (key, cells) in self.groups.live_groups() {
            let mut one = group_header;
            for value in key {
                let bytes = u64::try_from(value.held_bytes()).map_err(|_| Refusal::MemoryBound)?;
                one = one.checked_add(bytes).ok_or(Refusal::MemoryBound)?;
            }
            for cell in cells {
                one = one.checked_add(cell_value_held_bytes(cell)?).ok_or(Refusal::MemoryBound)?;
            }
            total = total.checked_add(one).ok_or(Refusal::MemoryBound)?;
        }
        Ok(total)
    }

    /// Current live groups in key order, identical to a fresh `JoinReduction::finish()`.
    pub fn snapshot_groups(&self) -> Result<Vec<Group>, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        Ok(self
            .groups
            .live_groups()
            .map(|(key, cells)| Group {
                key: key.clone(),
                measures: cells.iter().map(cell_to_value).collect(),
            })
            .collect())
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
        max_rows: usize,
        live_rows: usize,
    },
    UnionAll {
        branches: Vec<IntermediateNode>,
        max_rows: usize,
        live_rows: usize,
    },
}

struct RelationNode {
    relation: MaintainedRelation,
    inputs: Vec<RelationInputNode>,
}

fn project_intermediate_group(
    group: Group,
    dimension_names: &[String],
    measure_names: &[String],
    counted: bool,
    extend: &BTreeMap<String, Value>,
) -> Result<(JoinedRow, i64), Refusal> {
    if group.key.len() != dimension_names.len() || group.measures.len() != measure_names.len() {
        return Err(Refusal::InvalidPlan);
    }
    let mut row = JoinedRow::new();
    for (name, val) in dimension_names.iter().zip(group.key) {
        row.insert(name.clone(), val);
    }
    let mut copies: Option<i64> = None;
    for (name, val) in measure_names.iter().zip(group.measures) {
        if counted && name == "copies" {
            let Value::Int64(n) = val else {
                return Err(Refusal::InvalidMultiplicity);
            };
            if n < 1 {
                return Err(Refusal::InvalidMultiplicity);
            }
            copies = Some(n);
        } else {
            row.insert(name.clone(), val);
        }
    }
    for (name, val) in extend {
        row.insert(name.clone(), val.clone());
    }
    let mult = if counted {
        copies.ok_or(Refusal::InvalidPlan)?
    } else {
        1
    };
    Ok((row, mult))
}

impl IntermediateNode {
    fn build(
        spec: IntermediateSpec,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
    ) -> Result<(Self, BTreeMap<JoinedRow, i64>), Refusal> {
        if depth > MAX_MAINTAINED_INTERMEDIATE_DEPTH {
            return Err(Refusal::InvalidPlan);
        }
        match spec {
            IntermediateSpec::Query {
                node: node_spec,
                dimension_names,
                measure_names,
                counted,
                extend,
                max_rows,
            } => {
                if max_rows == 0
                    || dimension_names.len() != node_spec.spec.group_by.len()
                    || measure_names.len() != node_spec.spec.measures.len()
                {
                    return Err(Refusal::InvalidPlan);
                }
                if counted && node_spec.spec.group_by.is_empty() && node_spec.spec.empty_global {
                    return Err(Refusal::InvalidPlan);
                }
                let mut names = BTreeSet::new();
                for name in dimension_names.iter().chain(&measure_names).chain(extend.keys()) {
                    if name.is_empty() || !names.insert(name.as_str()) {
                        return Err(Refusal::InvalidPlan);
                    }
                }
                if counted && !measure_names.iter().any(|n| n == "copies") {
                    return Err(Refusal::InvalidPlan);
                }
                let built = RelationNode::build(*node_spec, depth, seen_sources)?;
                // Propagate any initial live groups (e.g. an empty global aggregate)
                // into the enclosing parent so empty-table seeds match fresh snapshots.
                let mut initial_rows: BTreeMap<JoinedRow, i64> = BTreeMap::new();
                let mut live_rows: usize = 0;
                for group in built.relation.snapshot_groups()? {
                    let (row, mult) = project_intermediate_group(
                        group,
                        &dimension_names,
                        &measure_names,
                        counted,
                        &extend,
                    )?;
                    let added = usize::try_from(mult).map_err(|_| Refusal::Overflow)?;
                    live_rows = live_rows.checked_add(added).ok_or(Refusal::RowBound)?;
                    if live_rows > max_rows {
                        return Err(Refusal::RowBound);
                    }
                    consolidate_entry(&mut initial_rows, row, mult)?;
                }
                Ok((
                    Self::Query {
                        node: Box::new(built),
                        dimension_names,
                        measure_names,
                        counted,
                        extend,
                        max_rows,
                        live_rows,
                    },
                    initial_rows,
                ))
            },
            IntermediateSpec::UnionAll { branches, max_rows } => {
                if max_rows == 0 || !(2..=MAX_MAINTAINED_UNION_BRANCHES).contains(&branches.len()) {
                    return Err(Refusal::InvalidPlan);
                }
                let mut built_branches = Vec::with_capacity(branches.len());
                let mut initial_rows: BTreeMap<JoinedRow, i64> = BTreeMap::new();
                let mut live_rows: usize = 0;
                for branch in branches {
                    let (node, init) = Self::build(branch, depth + 1, seen_sources)?;
                    for (row, weight) in init {
                        let added = usize::try_from(weight).map_err(|_| Refusal::Overflow)?;
                        live_rows = live_rows.checked_add(added).ok_or(Refusal::RowBound)?;
                        if live_rows > max_rows {
                            return Err(Refusal::RowBound);
                        }
                        consolidate_entry(&mut initial_rows, row, weight)?;
                    }
                    built_branches.push(node);
                }
                Ok((Self::UnionAll { branches: built_branches, max_rows, live_rows }, initial_rows))
            },
        }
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

    fn apply(&mut self, batch: &mut RelationBatch) -> Result<BTreeMap<JoinedRow, i64>, Refusal> {
        match self {
            Self::Query {
                node,
                dimension_names,
                measure_names,
                counted,
                extend,
                max_rows,
                live_rows,
            } => {
                let group_deltas = node.apply(batch)?;
                let mut row_deltas: BTreeMap<JoinedRow, i64> = BTreeMap::new();
                let mut row_count_delta: i128 = 0;
                for (group, weight) in group_deltas {
                    if weight == 0 {
                        continue;
                    }
                    let (row, mult) = project_intermediate_group(
                        group,
                        dimension_names,
                        measure_names,
                        *counted,
                        extend,
                    )?;
                    let effective = weight.checked_mul(mult).ok_or(Refusal::Overflow)?;
                    row_count_delta = row_count_delta
                        .checked_add(i128::from(effective))
                        .ok_or(Refusal::Overflow)?;
                    consolidate_entry(&mut row_deltas, row, effective)?;
                }
                let next = i128::try_from(*live_rows)
                    .map_err(|_| Refusal::Overflow)?
                    .checked_add(row_count_delta)
                    .ok_or(Refusal::Overflow)?;
                if next < 0 {
                    return Err(Refusal::InvalidMultiplicity);
                }
                let max = i128::try_from(*max_rows).map_err(|_| Refusal::Overflow)?;
                if next > max {
                    return Err(Refusal::RowBound);
                }
                *live_rows = usize::try_from(next).map_err(|_| Refusal::RowBound)?;
                Ok(row_deltas)
            },
            Self::UnionAll { branches, max_rows, live_rows } => {
                let mut combined: BTreeMap<JoinedRow, i64> = BTreeMap::new();
                let mut row_count_delta: i128 = 0;
                for branch in branches {
                    for (row, weight) in branch.apply(batch)? {
                        if weight == 0 {
                            continue;
                        }
                        row_count_delta = row_count_delta
                            .checked_add(i128::from(weight))
                            .ok_or(Refusal::Overflow)?;
                        consolidate_entry(&mut combined, row, weight)?;
                    }
                }
                let next = i128::try_from(*live_rows)
                    .map_err(|_| Refusal::Overflow)?
                    .checked_add(row_count_delta)
                    .ok_or(Refusal::Overflow)?;
                if next < 0 {
                    return Err(Refusal::InvalidMultiplicity);
                }
                let max = i128::try_from(*max_rows).map_err(|_| Refusal::Overflow)?;
                if next > max {
                    return Err(Refusal::RowBound);
                }
                *live_rows = usize::try_from(next).map_err(|_| Refusal::RowBound)?;
                Ok(combined)
            },
        }
    }
}

impl RelationNode {
    fn build(
        spec: RelationNodeSpec,
        depth: usize,
        seen_sources: &mut BTreeSet<usize>,
    ) -> Result<Self, Refusal> {
        if spec.inputs.len() != spec.spec.steps.len() + 1 {
            return Err(Refusal::InvalidPlan);
        }
        let mut relation = MaintainedRelation::new(spec.spec)?;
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
                    let (node, init_rows) = IntermediateNode::build(inter, depth + 1, seen_sources)?;
                    for (row, weight) in init_rows {
                        initial_batch.change(ordinal, row, weight)?;
                    }
                    inputs.push(RelationInputNode::Intermediate(node));
                },
            }
        }
        if !initial_batch.is_empty() {
            let _ = relation.apply_batch(initial_batch)?;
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

    fn apply(&mut self, batch: &mut RelationBatch) -> Result<Vec<(Group, i64)>, Refusal> {
        let mut local = RelationBatch::new();
        for (ordinal, input) in self.inputs.iter_mut().enumerate() {
            match input {
                RelationInputNode::Leaf { source_id } => {
                    if let Some(rows) = batch.relations.remove(source_id) {
                        for (row, weight) in rows {
                            local.change(ordinal, row, weight)?;
                        }
                    }
                },
                RelationInputNode::Intermediate(inter) => {
                    for (row, weight) in inter.apply(batch)? {
                        local.change(ordinal, row, weight)?;
                    }
                },
            }
        }
        if local.is_empty() {
            return Ok(Vec::new());
        }
        self.relation.apply_batch(local)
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
    /// contiguous source range `0..source_count`.
    pub fn new(root_spec: RelationNodeSpec, max_bytes: u64) -> Result<Self, Refusal> {
        let mut seen_sources = BTreeSet::new();
        let root = RelationNode::build(root_spec, 0, &mut seen_sources)?;
        let source_count = seen_sources.len();
        if source_count == 0
            || seen_sources.iter().enumerate().any(|(expected, &actual)| expected != actual)
        {
            return Err(Refusal::InvalidPlan);
        }
        let tree = Self { root, source_count, max_bytes, poisoned: false };
        if tree.retained_bytes() > max_bytes {
            return Err(Refusal::MemoryBound);
        }
        Ok(tree)
    }

    /// Wrap a single flat [`RelationSpec`] (depth 0, leaf inputs `0..=steps.len()`).
    pub fn from_flat(spec: RelationSpec) -> Result<Self, Refusal> {
        let max_bytes = spec.max_bytes;
        let inputs = (0..=spec.steps.len())
            .map(|source_id| RelationInputSpec::Leaf { source_id })
            .collect();
        Self::new(RelationNodeSpec { spec, inputs }, max_bytes)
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

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub fn retained_bytes(&self) -> u64 {
        (std::mem::size_of_val(self) as u64).saturating_add(self.root.retained_bytes())
    }

    /// Apply one consolidated leaf-source batch (`0..source_count`) bottom-up
    /// through all nested intermediates and return exact signed root group deltas.
    pub fn apply_batch(&mut self, mut batch: RelationBatch) -> Result<Vec<(Group, i64)>, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        if batch.relations.keys().any(|&src| src >= self.source_count) {
            self.poisoned = true;
            return Err(Refusal::InvalidPlan);
        }
        match self.root.apply(&mut batch) {
            Ok(deltas) => {
                if self.retained_bytes() > self.max_bytes {
                    self.poisoned = true;
                    return Err(Refusal::MemoryBound);
                }
                Ok(deltas)
            },
            Err(refusal) => {
                self.poisoned = true;
                Err(refusal)
            },
        }
    }

    /// Exact checked byte size of [`Self::snapshot_groups`] computed without cloning.
    pub fn snapshot_groups_bytes(&self) -> Result<u64, Refusal> {
        if self.poisoned {
            return Err(Refusal::Poisoned);
        }
        self.root.relation.snapshot_groups_bytes()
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

/// Conservative heap size helper for a single relation row in callers' budgets.
pub fn relation_row_bytes(row: &JoinedRow) -> u64 {
    joined_row_bytes(row)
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

    fn text(s: &str) -> Value {
        Value::Utf8(s.to_owned())
    }

    fn col(relation: usize, field: &str) -> TupleColumn {
        TupleColumn { relation, field: field.to_owned() }
    }

    fn col_expr(relation: usize, field: &str) -> ScalarExpr<TupleColumn> {
        ScalarExpr::Column(col(relation, field))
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
        let mut acc: BTreeMap<Value, (i64, i64, Option<i64>, Option<i64>)> = BTreeMap::new();
        for (o, c) in mid_tuples {
            let key = c.as_ref().and_then(|c| c.get("region")).filter(|v| !v.is_null());
            let mut matched = false;
            let mut emit = |r: Option<&JoinedRow>| {
                let tuple = ComposedTuple { relations: vec![Some(o.clone()), c.clone(), r.cloned()] };
                if !matching.holds(&|col: &TupleColumn| tuple.value(col)) {
                    return;
                }
                let territory = r.and_then(|r| r.get("territory")).cloned().unwrap_or(Value::Null);
                let cents = match o.get("cents") {
                    Some(Value::Int64(n)) => Some(*n),
                    _ => None,
                };
                let entry = acc.entry(territory).or_insert((0, 0, None, None));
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
                key: vec![territory],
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
                    },
                    JoinStepSpec {
                        mode: r_mode,
                        keys: vec![JoinKeyPair::column(1, "region", "code")],
                        key_mode: JoinKeyMode::Standard,
                        require_present: None,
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
            maintained.apply_batch(seed).unwrap();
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

            let deltas = maintained.apply_batch(b2).unwrap();
            assert!(!deltas.is_empty());
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );

            // Cut 3: partner count drops 1 -> 0 for c2, then 0 -> 1 on Cut 4.
            let mut b3 = RelationBatch::new();
            let k3 = customers.remove(1);
            b3.delete(1, [k3.clone()]).unwrap();
            maintained.apply_batch(b3).unwrap();
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );

            let mut b4 = RelationBatch::new();
            b4.change(1, k3.clone(), 1).unwrap();
            customers.push(k3);
            maintained.apply_batch(b4).unwrap();
            assert_eq!(
                maintained.page(&order, None, 1024).unwrap().groups,
                snapshot_chain(&orders, &customers, &regions, c_mode, r_mode, matching.clone(), &order),
            );
        }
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
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "status")],
                measures: vec![RelationMeasure::Count],
                empty_global: false,
                group_limit: 16,
                max_bytes: OPERATOR_STATE_BYTES,
            };
            let mut rel = MaintainedRelation::new(spec).unwrap();
            let mut seed = RelationBatch::new();
            seed.change(0, row(&[("id", text("o1")), ("number", text("A-1")), ("status", text("open"))]), 1).unwrap();
            seed.change(1, row(&[("id", text("a1")), ("number", text("A-1"))]), 1).unwrap();
            seed.change(1, row(&[("id", text("a2")), ("number", text("A-1"))]), 1).unwrap();
            rel.apply_batch(seed).unwrap();

            let mut drop_one = RelationBatch::new();
            drop_one.delete(1, [row(&[("id", text("a1")), ("number", text("A-1"))])]).unwrap();
            assert!(rel.apply_batch(drop_one).unwrap().is_empty());

            let mut drop_last = RelationBatch::new();
            drop_last.delete(1, [row(&[("id", text("a2")), ("number", text("A-1"))])]).unwrap();
            assert!(!rel.apply_batch(drop_last).unwrap().is_empty());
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
                },
                JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![
                        JoinKeyPair::column(1, "k1", "k1"),
                        JoinKeyPair::column(1, "k2", "k2"),
                    ],
                    key_mode: JoinKeyMode::NullSafe,
                    require_present: Some(1),
                },
            ],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "id"), col_expr(2, "tag")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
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
        rel.apply_batch(seed.clone()).unwrap();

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
        rel_unguarded.apply_batch(seed).unwrap();
        assert_eq!(rel_unguarded.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a1"), text("matched_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a2"), text("both_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a3"), Value::Null], measures: vec![Value::Int64(1)] },
        ]);
    }

    #[test]
    fn computed_dimensions_measures_and_three_valued_expr_predicates_match_snapshot() {
        // Verifies F13-Q6: `not(null_bool)` evaluates to Null (falsy), while `not(null > 1)` evaluates to true!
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
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let mut seed = RelationBatch::new();
        // Kept: flag=false -> not(false)=true; score=Null -> not(Null > 10)=true!
        let r1 = row(&[
            ("id", text("1")), ("flag", Value::Bool(false)), ("score", Value::Null),
            ("price", Value::Int64(10)), ("qty", Value::Int64(6)),
            ("fee", Value::Decimal { scale: 2, unscaled: 125 }),
        ]);
        // Rejected by F13-Q6 3-valued logic: flag=Null -> not(Null)=Null (falsy)!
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
        rel.apply_batch(seed).unwrap();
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
        rel.apply_batch(del).unwrap();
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
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col_expr(0, "src")],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::Sum(col_expr(1, "paid")),
                ],
                empty_global: false,
                group_limit: 32,
                max_bytes: OPERATOR_STATE_BYTES,
            },
            inputs: vec![
                RelationInputSpec::Intermediate(base_union),
                RelationInputSpec::Intermediate(right_payments),
            ],
        };
        let mut tree = MaintainedTree::new(root_spec, OPERATOR_STATE_BYTES).unwrap();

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
        tree.apply_batch(seed).unwrap();
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a")], measures: vec![Value::Int64(2), Value::Int64(100)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(50)] },
        ]);

        // Simultaneous update: delete 1 of 2 duplicate orders_a (copies 2->1) AND add payment +10 (paid 50->60)!
        let mut step = RelationBatch::new();
        step.delete(0, [a1]).unwrap();
        let p3 = row(&[("id", text("p3")), ("acct", text("c1")), ("cents", Value::Int64(10))]);
        step.change(2, p3, 1).unwrap();
        tree.apply_batch(step).unwrap();
        assert_eq!(tree.snapshot_groups().unwrap(), vec![
            Group { key: vec![text("a")], measures: vec![Value::Int64(1), Value::Int64(60)] },
            Group { key: vec![text("b")], measures: vec![Value::Int64(1), Value::Int64(60)] },
        ]);

        // Delete last orders_a row -> "a" group disappears completely while "b" stays live!
        let mut del_last = RelationBatch::new();
        del_last.delete(0, [a2]).unwrap();
        tree.apply_batch(del_last).unwrap();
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
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let mut b = RelationBatch::new();
        b.change(0, row(&[("k", text("a")), ("v", Value::Float64(F64(1.5)))]), 1).unwrap();
        b.change(0, row(&[("k", text("b")), ("v", Value::Float64(F64(2.5)))]), 1).unwrap();
        assert_eq!(rel.apply_batch(b), Err(Refusal::GroupBound));
        assert!(rel.is_poisoned());
        assert_eq!(rel.snapshot_groups(), Err(Refusal::Poisoned));

        let tight = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "k")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            max_bytes: 32,
        };
        let mut tight_rel = MaintainedRelation::new(tight).unwrap();
        let mut b2 = RelationBatch::new();
        b2.change(0, row(&[("k", text("long-key-exceeding-32-bytes-budget"))]), 1).unwrap();
        assert_eq!(tight_rel.apply_batch(b2), Err(Refusal::MemoryBound));
        assert!(tight_rel.is_poisoned());
    }

    #[test]
    fn tier2_probed_key_scope_refuses_untracked_left_key_before_emitting_wrong_delta() {
        let spec = RelationSpec {
            steps: vec![JoinStepSpec {
                mode: Mode::Left,
                keys: vec![JoinKeyPair::column(0, "customer", "number")],
                key_mode: JoinKeyMode::Standard,
                require_present: None,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(1, "region")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let known = BTreeSet::from([JoinKey::new(vec![text("c1")]).unwrap()]);
        rel.set_partner_scope(0, PartnerScope::ProbedKeys(known)).unwrap();

        let mut seed = RelationBatch::new();
        seed.change(0, row(&[("id", text("o1")), ("customer", text("c1"))]), 1).unwrap();
        seed.change(1, row(&[("number", text("c1")), ("region", text("eu"))]), 1).unwrap();
        rel.apply_batch(seed).unwrap();

        let mut untracked = RelationBatch::new();
        untracked.change(0, row(&[("id", text("o2")), ("customer", text("c2"))]), 1).unwrap();
        assert_eq!(rel.apply_batch(untracked), Err(Refusal::KeyOutOfScope));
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
        let deltas = rel.apply_batch(insert).unwrap();
        assert_eq!(deltas.len(), 2);
        assert_eq!(
            rel.snapshot_groups().unwrap(),
            vec![Group { key: vec![], measures: vec![Value::Int64(1), Value::Int64(42)] }]
        );

        let mut remove = RelationBatch::new();
        remove.delete(0, [row(&[("id", text("o1")), ("amount", Value::Int64(42))])]).unwrap();
        rel.apply_batch(remove).unwrap();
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
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut tree = MaintainedTree::from_flat(spec).unwrap();
        let mut batch = RelationBatch::new();
        batch.change(0, row(&[("team", text("alpha")), ("label", text(&"x".repeat(512)))]), 1).unwrap();
        batch.change(0, row(&[("team", text("beta")), ("label", text(&"y".repeat(256)))]), 1).unwrap();
        tree.apply_batch(batch).unwrap();

        let exact_pre_clone = tree.snapshot_groups_bytes().unwrap();
        let cloned = tree.snapshot_groups().unwrap();
        let exact_cloned: u64 = cloned.iter().map(crate::query::group_page::group_bytes).sum();
        assert_eq!(exact_pre_clone, exact_cloned);
        assert!(exact_pre_clone < tree.retained_bytes());

        // Tight max_bytes refuses inside finish_within_budget before publishing oversized groups.
        let mut tight = MaintainedRelation::new(RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col_expr(0, "team")],
            measures: vec![RelationMeasure::Max(col_expr(0, "label"))],
            empty_global: false,
            group_limit: 16,
            max_bytes: 1024,
        }).unwrap();
        let mut huge_batch = RelationBatch::new();
        huge_batch.change(0, row(&[("team", text("g1")), ("label", text(&"z".repeat(4096)))]), 1).unwrap();
        assert_eq!(tight.apply_batch(huge_batch), Err(Refusal::MemoryBound));
        assert!(tight.is_poisoned());
        assert_eq!(tight.snapshot_groups_bytes(), Err(Refusal::Poisoned));
    }
}
