//! Passive native multiway delta join, staged tuple-predicate filtering, and
//! grouped aggregation over admitted full-image streams.
//!
//! Each relationship `s` in `0..steps.len()` joins the composed tuple stream of
//! earlier relations `0..=s` with relation `s + 1` via a bidirectional
//! [`DeltaJoin`]. Both sides are indexed by join key, so:
//! * reverse lookups from any child relation propagate upward in `O(log n)`
//!   without rescanning untouched relations;
//! * new keys on either side match immediately against the opposite index
//!   without reseeding;
//! * `Left`, `Semi`, and `Anti` transitions fire only when a key's partner set
//!   crosses empty/non-empty (`0 -> 1` or `1 -> 0`), keeping `2 -> 1` silent
//!   for `Semi` and `Anti` joins.
//!
//! Output groups are maintained in [`Groups`] and paged through RTDB's exact
//! [`order_groups`] so incremental output matches fresh snapshot folding at
//! every cut. Any error poisons the operator so half-applied state is never
//! served.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    model::Value,
    query::{
        Group,
        equijoin::{JoinedRow, Mode},
        group_page::{GroupOrder, GroupPage, order_groups},
        join_chain::{MAX_RELATIONSHIPS, TupleColumn},
        tuple_predicate::TuplePredicate,
    },
    workspace::fields_bytes,
};

use super::{Cell, DeltaJoin, Groups, Join, Reduction, Refusal, Side, consolidate_entry};

static NULL: Value = Value::Null;

/// Whether join keys use standard SQL null non-matching or null-safe equality.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JoinKeyMode {
    /// Any null or absent key component matches nothing.
    #[default]
    Standard,
    /// Null matches null across present rows (`IS NOT DISTINCT FROM`).
    /// An unmatched relation slot from an earlier outer join still never matches.
    NullSafe,
}

/// One equality key pair connecting an earlier relation's field to the newly
/// joined relation's field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinKeyPair {
    /// Earlier relation index (`0` is base; `n` is introduced by step `n - 1`).
    pub left_relation: usize,
    pub left_field: String,
    pub right_field: String,
}

/// One relationship step in a maintained join tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinStepSpec {
    pub mode: Mode,
    pub keys: Vec<JoinKeyPair>,
    pub key_mode: JoinKeyMode,
}

/// One grouped measure maintained over the joined tuple stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationMeasure {
    Count,
    CountField(TupleColumn),
    Sum(TupleColumn),
    Average(TupleColumn),
    Min(TupleColumn),
    Max(TupleColumn),
}

impl RelationMeasure {
    fn reduction(&self) -> Reduction {
        match self {
            Self::Count | Self::CountField(_) => Reduction::Count,
            Self::Sum(_) => Reduction::Sum,
            Self::Average(_) => Reduction::Average,
            Self::Min(_) => Reduction::Min,
            Self::Max(_) => Reduction::Max,
        }
    }

    fn column(&self) -> Option<&TupleColumn> {
        match self {
            Self::Count => None,
            Self::CountField(col) | Self::Sum(col) | Self::Average(col) | Self::Min(col) | Self::Max(col) => Some(col),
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
    /// Output group dimensions (`0..=64`).
    pub group_by: Vec<TupleColumn>,
    /// Output group measures (`1..=16`).
    pub measures: Vec<RelationMeasure>,
    /// Emit one zero/null group when `group_by` is empty and no tuple matches.
    pub empty_global: bool,
    /// Maximum number of live groups admitted (`>= 1`).
    pub group_limit: usize,
    /// Maximum retained and transient fanout bytes admitted.
    pub max_bytes: u64,
}

/// Consolidated per-relation Z-set deltas for one cut or commit batch.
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

    fn left_key(&self, step: &JoinStepSpec) -> Option<Vec<Value>> {
        let mut key = Vec::with_capacity(step.keys.len());
        for pair in &step.keys {
            // An absent outer-joined relation slot never fabricates a null-safe match.
            let row = self.relations.get(pair.left_relation)?.as_ref()?;
            let value = row.get(&pair.left_field).unwrap_or(&NULL);
            if step.key_mode == JoinKeyMode::Standard && value.is_null() {
                return None;
            }
            key.push(value.clone());
        }
        Some(key)
    }
}

fn right_key(row: &JoinedRow, step: &JoinStepSpec) -> Option<Vec<Value>> {
    let mut key = Vec::with_capacity(step.keys.len());
    for pair in &step.keys {
        let value = row.get(&pair.right_field).unwrap_or(&NULL);
        if step.key_mode == JoinKeyMode::Standard && value.is_null() {
            return None;
        }
        key.push(value.clone());
    }
    Some(key)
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

fn cell_to_value(cell: &Cell<Value>) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Integer(n) => Value::Int64(*n),
        Cell::Float(f) => Value::Float64(*f),
        Cell::Ordered(v) => v.clone(),
    }
}

fn measure_cell(tuple: &ComposedTuple, measure: &RelationMeasure) -> Result<Cell<Value>, Refusal> {
    match measure {
        RelationMeasure::Count => Ok(Cell::Integer(1)),
        RelationMeasure::CountField(col) => {
            let value = tuple.value(col);
            if value.is_null() { Ok(Cell::Null) } else { Ok(Cell::Integer(1)) }
        },
        RelationMeasure::Sum(col) | RelationMeasure::Average(col) => match tuple.value(col) {
            Value::Null => Ok(Cell::Null),
            Value::Int64(n) => Ok(Cell::Integer(*n)),
            Value::Float64(f) => Ok(Cell::Float(*f)),
            _ => Err(Refusal::InvalidMeasure),
        },
        RelationMeasure::Min(col) | RelationMeasure::Max(col) => {
            let value = tuple.value(col);
            if value.is_null() { Ok(Cell::Null) } else { Ok(Cell::Ordered(value.clone())) }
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
    ProbedKeys(BTreeSet<Vec<Value>>),
}

/// Native multiway incremental join + filter + group-by-aggregate operator.
pub struct MaintainedRelation {
    spec: RelationSpec,
    stages: Vec<TuplePredicate<TupleColumn>>,
    joins: Vec<DeltaJoin<Vec<Value>, ComposedTuple>>,
    partner_scopes: Vec<PartnerScope>,
    groups: Groups<Vec<Value>, Value>,
    poisoned: bool,
}

impl MaintainedRelation {
    pub fn new(spec: RelationSpec) -> Result<Self, Refusal> {
        if spec.steps.len() > MAX_RELATIONSHIPS || spec.measures.is_empty() || spec.group_limit == 0 {
            return Err(Refusal::InvalidPlan);
        }
        for (step_idx, step) in spec.steps.iter().enumerate() {
            if step.keys.is_empty() {
                return Err(Refusal::InvalidPlan);
            }
            for pair in &step.keys {
                if pair.left_relation > step_idx {
                    return Err(Refusal::InvalidPlan);
                }
                validate_emitted_relation(pair.left_relation, &spec.steps)?;
            }
        }
        for col in &spec.group_by {
            validate_emitted_relation(col.relation, &spec.steps)?;
        }
        for measure in &spec.measures {
            if let Some(col) = measure.column() {
                validate_emitted_relation(col.relation, &spec.steps)?;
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
        self.joins.get(step).and_then(|join| join.matches(side, &key.to_vec())).is_some()
    }

    /// Number of distinct tuples/rows indexed under `key` on `side` of join `step`.
    pub fn partner_count(&self, step: usize, side: Side, key: &[Value]) -> usize {
        self.joins
            .get(step)
            .and_then(|join| join.matches(side, &key.to_vec()))
            .map_or(0, BTreeMap::len)
    }

    /// Total retained state bytes across all join indexes, tracked partner
    /// scopes, and group accumulators.
    pub fn retained_bytes(&self) -> u64 {
        let mut bytes = std::mem::size_of_val(self) as u64;
        for join in &self.joins {
            bytes = bytes.saturating_add(join.retained_bytes(
                |key| value_vec_bytes(key),
                composed_tuple_bytes,
            ));
        }
        for scope in &self.partner_scopes {
            if let PartnerScope::ProbedKeys(keys) = scope {
                for key in keys {
                    bytes = bytes.saturating_add(64).saturating_add(value_vec_bytes(key));
                }
            }
        }
        bytes = bytes.saturating_add(self.groups.retained_bytes(
            |key| value_vec_bytes(key),
            |value| value.held_bytes() as u64,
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
                    || stage0.holds_checked(&|col: &TupleColumn| tuple.value(col)).map_err(|_| Refusal::Overflow)?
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

            let left_items: Vec<(Option<Vec<Value>>, ComposedTuple, i64)> = current_delta
                .into_iter()
                .map(|(tuple, weight)| {
                    let key = tuple.left_key(step);
                    (key, tuple, weight)
                })
                .collect();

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

            // Wrap each right row in a 1-slot ComposedTuple so DeltaJoin<Vec<Value>, ComposedTuple>
            // holds both sides symmetrically without extra type plumbing.
            let right_items: Vec<(Option<Vec<Value>>, ComposedTuple, i64)> = right_rows
                .into_iter()
                .filter(|(_, weight)| *weight != 0)
                .map(|(row, weight)| {
                    let key = right_key(&row, step);
                    (key, ComposedTuple::base(row), weight)
                })
                .collect();

            let mut next_delta: BTreeMap<ComposedTuple, i64> = BTreeMap::new();
            self.joins[s].apply_batch(left_items, right_items, |left, right, weight| {
                let left_tuple = left.expect("Every emitted join tuple has a left prefix");
                let right_row = right.and_then(|wrapped| wrapped.relations.first().and_then(Option::as_ref));
                let next_tuple = left_tuple.extend(right_row, emits_right);
                if !post_filter.is_trivial()
                    && !post_filter
                        .holds_checked(&|col: &TupleColumn| next_tuple.value(col))
                        .map_err(|_| Refusal::Overflow)?
                {
                    return Ok(());
                }
                let entry_cost = composed_tuple_bytes(&next_tuple)
                    .saturating_add(72)
                    .saturating_mul(weight.unsigned_abs().max(1));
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
            let key: Vec<Value> = self.spec.group_by.iter().map(|col| tuple.value(col).clone()).collect();
            cells.clear();
            for measure in &self.spec.measures {
                cells.push(measure_cell(&tuple, measure)?);
            }
            self.groups.change(key, &cells, weight)?;
        }

        let global = (self.spec.group_by.is_empty() && self.spec.empty_global).then(Vec::new);
        let mut group_deltas = Vec::new();
        self.groups.finish(global, |key, cells, weight| {
            group_deltas.push((
                Group {
                    key: key.clone(),
                    measures: cells.iter().map(cell_to_value).collect(),
                },
                weight,
            ));
        })?;

        if self.retained_bytes() > self.spec.max_bytes {
            return Err(Refusal::MemoryBound);
        }
        Ok(group_deltas)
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
                        keys: vec![JoinKeyPair {
                            left_relation: 0,
                            left_field: "customer".into(),
                            right_field: "number".into(),
                        }],
                        key_mode: JoinKeyMode::Standard,
                    },
                    JoinStepSpec {
                        mode: r_mode,
                        keys: vec![JoinKeyPair {
                            left_relation: 1,
                            left_field: "region".into(),
                            right_field: "code".into(),
                        }],
                        key_mode: JoinKeyMode::Standard,
                    },
                ],
                matching: matching.clone(),
                group_by: vec![col(2, "territory")],
                measures: vec![
                    RelationMeasure::Count,
                    RelationMeasure::Sum(col(0, "cents")),
                    RelationMeasure::Min(col(0, "cents")),
                    RelationMeasure::Max(col(0, "cents")),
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
                row(&[("id", text("o5")), ("customer", text("c1")), ("cents", Value::Int64(5))]), // filtered out (< 10)
            ];
            let mut customers = vec![
                row(&[("id", text("k1")), ("number", text("c1")), ("region", text("r1"))]),
                row(&[("id", text("k2")), ("number", text("c1")), ("region", text("r1"))]), // duplicate right partner
                row(&[("id", text("k3")), ("number", text("c2")), ("region", text("r2"))]),
                row(&[("id", text("k4")), ("number", text("c9")), ("region", text("r1"))]), // pre-existing partner for future new key!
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

            // Cut 2: multi-op batch:
            // - retract one duplicate extremum (o1, cents=50) while o2 (cents=50) remains;
            // - retract duplicate right partner k2 (2 -> 1 for c1);
            // - insert new order o6 with brand-new key c9 (matches pre-existing k4 via reverse index, zero reseed!);
            // - rename region r2's territory from "us" to "amer" (reverse lookup 2 joins away!).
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

            // Cut 3: partner count drops 1 -> 0 for c2 (retract k3), then 0 -> 1 on Cut 4!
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
                    keys: vec![JoinKeyPair {
                        left_relation: 0,
                        left_field: "number".into(),
                        right_field: "number".into(),
                    }],
                    key_mode: JoinKeyMode::Standard,
                }],
                matching: TuplePredicate::All(vec![]),
                group_by: vec![col(0, "status")],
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

            // Dropping 2 -> 1 partners emits ZERO group delta!
            let mut drop_one = RelationBatch::new();
            drop_one.delete(1, [row(&[("id", text("a1")), ("number", text("A-1"))])]).unwrap();
            assert!(rel.apply_batch(drop_one).unwrap().is_empty());

            // Dropping 1 -> 0 partners flips membership and emits non-empty delta!
            let mut drop_last = RelationBatch::new();
            drop_last.delete(1, [row(&[("id", text("a2")), ("number", text("A-1"))])]).unwrap();
            assert!(!rel.apply_batch(drop_last).unwrap().is_empty());
        }
    }

    #[test]
    fn composite_null_safe_keys_match_present_nulls_but_never_absent_outer_partners() {
        // A LEFT JOIN B (standard) LEFT JOIN_exact C (null-safe on (b.k1, b.k2) = (c.k1, c.k2))
        let spec = RelationSpec {
            steps: vec![
                JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![JoinKeyPair { left_relation: 0, left_field: "b_id".into(), right_field: "id".into() }],
                    key_mode: JoinKeyMode::Standard,
                },
                JoinStepSpec {
                    mode: Mode::Left,
                    keys: vec![
                        JoinKeyPair { left_relation: 1, left_field: "k1".into(), right_field: "k1".into() },
                        JoinKeyPair { left_relation: 1, left_field: "k2".into(), right_field: "k2".into() },
                    ],
                    key_mode: JoinKeyMode::NullSafe,
                },
            ],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col(0, "id"), col(2, "tag")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let mut seed = RelationBatch::new();
        // a1 matches b1 (whose k2 is explicit null -> MUST match c_null)
        // a2 has NO matching b -> absent b MUST NOT match c_null even under NullSafe!
        seed.change(0, row(&[("id", text("a1")), ("b_id", text("b1"))]), 1).unwrap();
        seed.change(0, row(&[("id", text("a2")), ("b_id", text("missing"))]), 1).unwrap();
        seed.change(1, row(&[("id", text("b1")), ("k1", Value::Int64(1)), ("k2", Value::Null)]), 1).unwrap();
        seed.change(2, row(&[("k1", Value::Int64(1)), ("k2", Value::Null), ("tag", text("matched_null"))]), 1).unwrap();
        seed.change(2, row(&[("k1", Value::Null), ("k2", Value::Null), ("tag", text("both_null"))]), 1).unwrap();
        rel.apply_batch(seed).unwrap();

        let groups = rel.snapshot_groups().unwrap();
        assert_eq!(groups, vec![
            Group { key: vec![text("a1"), text("matched_null")], measures: vec![Value::Int64(1)] },
            Group { key: vec![text("a2"), Value::Null], measures: vec![Value::Int64(1)] },
        ]);
    }

    #[test]
    fn memory_and_group_bounds_poison_atomically_without_exposing_partial_state() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col(0, "k")],
            measures: vec![RelationMeasure::Sum(col(0, "v"))],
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

        // Tight memory bound refuses MemoryBound and poisons.
        let tight = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col(0, "k")],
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
                keys: vec![JoinKeyPair {
                    left_relation: 0,
                    left_field: "customer".into(),
                    right_field: "number".into(),
                }],
                key_mode: JoinKeyMode::Standard,
            }],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![col(1, "region")],
            measures: vec![RelationMeasure::Count],
            empty_global: false,
            group_limit: 16,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
        let known = BTreeSet::from([vec![text("c1")]]);
        rel.set_partner_scope(0, PartnerScope::ProbedKeys(known)).unwrap();

        let mut seed = RelationBatch::new();
        seed.change(0, row(&[("id", text("o1")), ("customer", text("c1"))]), 1).unwrap();
        seed.change(1, row(&[("number", text("c1")), ("region", text("eu"))]), 1).unwrap();
        rel.apply_batch(seed).unwrap();

        // A new left key "c2" outside the Tier-2 probed set MUST refuse KeyOutOfScope
        // and poison before emitting a phantom unmatched null-region row.
        let mut untracked = RelationBatch::new();
        untracked.change(0, row(&[("id", text("o2")), ("customer", text("c2"))]), 1).unwrap();
        assert_eq!(rel.apply_batch(untracked), Err(Refusal::KeyOutOfScope));
        assert!(rel.is_poisoned());
        assert_eq!(rel.snapshot_groups(), Err(Refusal::Poisoned));
    }

    #[test]
    fn empty_global_group_is_present_before_first_batch() {
        let spec = RelationSpec {
            steps: vec![],
            matching: TuplePredicate::All(vec![]),
            group_by: vec![],
            measures: vec![RelationMeasure::Count, RelationMeasure::Sum(col(0, "amount"))],
            empty_global: true,
            group_limit: 16,
            max_bytes: OPERATOR_STATE_BYTES,
        };
        let mut rel = MaintainedRelation::new(spec).unwrap();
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
    }
}
