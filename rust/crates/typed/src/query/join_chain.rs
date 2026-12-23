//! Passive composition of several equality joins over one base relation.
//!
//! Relation 0 is the base. Relationship `n` joins relation `n + 1` by one key to a field of an earlier relation, so the
//! relationships form a tree: a chain (orders, customers, regions) or a star. The caller reads each relation through its
//! own admission at one cut, matches it with [`super::equijoin`] and composes the tuples here. The last relationship
//! folds straight into a [`JoinReduction`](super::equijoin::JoinReduction), so its pairs are never held.
//!
//! [`order`] chooses the order the relationships run in. A relationship extends a tuple by what its `from` field alone
//! decides, whatever the tuple's other relations hold, so every order that runs a relation after the one it reads its
//! key from yields the same multiset of tuples, under every mode. The order therefore changes work and never a group.
use super::{
    NULL,
    equijoin::{JoinKey, JoinedRow, KeyEquality, MAX_JOIN_KEYS, Mode, SIDE_LIMIT, entry, key_of},
    tuple_expr::{ScalarError, ScalarExpr},
    tuple_predicate::TuplePredicate,
};
use crate::{
    errors::INVALID_PREDICATE,
    model::Value,
    read::Admission,
    workspace::{checked_add_bytes, checked_fields_bytes, exhausted, fields_bytes},
};
use rtdb_value::error::{Anomaly, Result};

/// The most relationships one request composes.
pub const MAX_RELATIONSHIPS: usize = 7;

/// Exact facts about one relationship, as the caller's admission established them. No estimate enters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Relationship {
    /// The relation whose field is the left key: 0 is the base and `n` the relation of relationship `n - 1`.
    pub from: usize,
    pub mode: Mode,
    /// The right key is unique, so a tuple has at most one partner.
    pub unique: bool,
}

/// Exact facts about a composite or computed relationship whose left key expressions may read fields
/// from one or several earlier relations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DagRelationship {
    /// Every earlier relation read by this relationship's left key expressions (0 is the base,
    /// `n` is the relation of relationship `n - 1`).
    pub parents: Vec<usize>,
    pub mode: Mode,
    /// The right key is unique, so a tuple has at most one partner.
    pub unique: bool,
}

pub(crate) const fn widening(mode: Mode, unique: bool) -> u8 {
    match (mode, unique) {
        (Mode::Semi | Mode::Anti, _) | (Mode::Inner, true) => 0,
        (Mode::Left, true) => 1,
        (Mode::Inner | Mode::Left, false) => 2,
    }
}

/// The order to run the relationships in: of those whose left relation is already composed, the one that widens its
/// input least, ties in declared order. Relationships that only drop tuples run first and a fan-out runs as late as its
/// dependents allow. A semi or anti relation emits no field, so a relationship that reads its key refuses.
pub fn order(relationships: &[Relationship]) -> Result<Vec<usize>> {
    let dag: Vec<DagRelationship> = relationships
        .iter()
        .map(|relationship| DagRelationship {
            parents: vec![relationship.from],
            mode: relationship.mode,
            unique: relationship.unique,
        })
        .collect();
    order_dag(&dag)
}

/// Generalized topological execution order for relationships whose composite or computed left keys
/// may reference multiple earlier relations. Every parent must emit its rows (base, inner, or left).
pub fn order_dag(relationships: &[DagRelationship]) -> Result<Vec<usize>> {
    order_dag_with_barriers(relationships, &[])
}

/// Topological execution order honoring both parent dependencies and explicit extra precedence
/// barriers (`barriers[at]` lists 0-based earlier steps `< at` that must execute before `at`,
/// e.g. for noncommuting joins or fallible scalar-expression effect barriers).
pub fn order_dag_with_barriers(relationships: &[DagRelationship], barriers: &[Vec<usize>]) -> Result<Vec<usize>> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    if !(1..=MAX_RELATIONSHIPS).contains(&relationships.len()) {
        return Err(invalid("A join names 1 to 7 relationships"));
    }
    if !barriers.is_empty() && barriers.len() != relationships.len() {
        return Err(invalid("Join ordering barriers must match relationship count"));
    }
    for (at, relationship) in relationships.iter().enumerate() {
        for &from in &relationship.parents {
            let emitted = match from.checked_sub(1) {
                None => true,
                Some(parent) => relationships.iter().take(at).nth(parent)
                    .is_some_and(|parent| matches!(parent.mode, Mode::Inner | Mode::Left)),
            };
            if !emitted {
                return Err(invalid("A relationship joins from an earlier relation that emits its rows"));
            }
        }
        if let Some(required) = barriers.get(at) {
            for &earlier in required {
                if earlier >= at {
                    return Err(invalid("A join ordering barrier must reference an earlier relationship"));
                }
            }
        }
    }
    let mut order: Vec<usize> = Vec::with_capacity(relationships.len());
    while order.len() < relationships.len() {
        let next = relationships
            .iter()
            .enumerate()
            .filter(|(at, _)| !order.contains(at))
            .filter(|&(at, relationship)| {
                let parents_ready = relationship
                    .parents
                    .iter()
                    .all(|&from| from.checked_sub(1).is_none_or(|parent| order.contains(&parent)));
                let barriers_ready = barriers
                    .get(at)
                    .is_none_or(|required| required.iter().all(|earlier| order.contains(earlier)));
                parents_ready && barriers_ready
            })
            .map(|(at, relationship)| (widening(relationship.mode, relationship.unique), at))
            .min()
            .map(|(_, at)| at)
            .ok_or_else(|| invalid("A relationship joins from an earlier relation that emits its rows"))?;
        order.push(next);
    }
    Ok(order)
}

/// The name of a relation's field in a composed tuple. The ordinal holds no dot, so two relations never collide.
pub fn column(relation: usize, field: &str) -> String {
    format!("{relation}.{field}")
}

/// A relation's field, as a predicate over the composed tuple names it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TupleColumn {
    /// 0 is the base and `n` the relation of relationship `n - 1`.
    pub relation: usize,
    pub field: String,
}

/// Per-relationship legality inputs for staging a post-join [`TuplePredicate`]
/// without altering observable errors, short-circuiting, or left null extensions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StageStep {
    /// Join mode of this relationship (`Inner`, `Left`, `Semi`, or `Anti`).
    pub mode: Mode,
    /// True iff executing this relationship step can raise a runtime [`ScalarError`]
    /// (for example via a fallible left join-key expression or fallible `on_predicate`).
    /// No post-join conjunct — even a safe one — may be staged ahead of a fallible
    /// join step, because dropping a tuple early could suppress that join step's error.
    pub fallible_eval: bool,
}

/// Split a predicate over complete tuples into what each step of `run` can test: entry 0 once the base is read, entry
/// `p + 1` once `run[p]` is composed, and entry `run.len()` once every relationship has completed. Safe leading
/// conjuncts run at their earliest ready stage (shrinking held tuples without changing answers or errors); starting at
/// the first fallible conjunct, that conjunct and every subsequent conjunct wait for the final surviving-tuple stage in
/// declared left-to-right order.
pub fn stages(
    predicate: TuplePredicate<TupleColumn>, relationships: &[Relationship], run: &[usize],
) -> Result<Vec<TuplePredicate<TupleColumn>>> {
    let modes: Vec<Mode> = relationships.iter().map(|relationship| relationship.mode).collect();
    stages_for_modes(predicate, &modes, run)
}

/// Split a tuple predicate across execution order `run` given each relationship's join [`Mode`],
/// assuming join steps themselves perform only non-fallible key/match evaluation.
/// Callers with fallible computed join keys or fallible `on_predicate`s should call [`stages_for_steps`].
pub fn stages_for_modes(
    predicate: TuplePredicate<TupleColumn>, modes: &[Mode], run: &[usize],
) -> Result<Vec<TuplePredicate<TupleColumn>>> {
    let steps: Vec<StageStep> = modes
        .iter()
        .copied()
        .map(|mode| StageStep { mode, fallible_eval: false })
        .collect();
    stages_for_steps(predicate, &steps, run)
}

/// Single authoritative post-join predicate staging rule shared across physical execution orders
/// (fresh grouped joins, partitioned windows) and declared-order maintained views.
///
/// 1. Validates `predicate`, verifies that `run` is a bijection on `0..steps.len()`, and verifies
///    that every referenced relation emits rows (`0` or an `Inner`/`Left` step).
/// 2. Computes `min_stage` as the stage strictly after the last step in `run` with `fallible_eval == true`
///    (or `0` if none). No post-join conjunct — even a safe one — runs ahead of a fallible join step.
/// 3. Walks the flattened left-to-right `predicate.conjuncts()`:
///    - Safe leading conjuncts (before the first fallible conjunct) stage at `ready.max(min_stage)`,
///      preserving legal early pushdown.
///    - Starting at the first fallible conjunct, that conjunct and every subsequent conjunct (including
///      later safe ones) are pinned to the final stage `run.len()` in exact declared left-to-right order.
///      Fallible post-join expressions therefore execute only on surviving logical tuples, and no later
///      safe `false` conjunct can overtake an earlier error.
pub fn stages_for_steps(
    predicate: TuplePredicate<TupleColumn>, steps: &[StageStep], run: &[usize],
) -> Result<Vec<TuplePredicate<TupleColumn>>> {
    let invalid = |detail| Anomaly::from_code(INVALID_PREDICATE, detail);
    predicate.check()?;
    if run.len() != steps.len() {
        return Err(invalid("A join execution order must match relationship count"));
    }
    let mut step_pos = vec![None; steps.len()];
    for (pos, &step) in run.iter().enumerate() {
        let Some(slot) = step_pos.get_mut(step) else {
            return Err(invalid("A join execution order names an unknown relationship"));
        };
        if slot.replace(pos).is_some() {
            return Err(invalid("A join execution order repeats a relationship"));
        }
    }
    let final_stage = run.len();
    let min_stage = run
        .iter()
        .enumerate()
        .filter_map(|(pos, &step)| steps.get(step).is_some_and(|step| step.fallible_eval).then_some(pos + 1))
        .max()
        .unwrap_or(0);

    let mut stages: Vec<Vec<_>> = (0..=final_stage).map(|_| Vec::new()).collect();
    let mut pin_to_final = false;
    for conjunct in predicate.conjuncts() {
        let mut ready = 0usize;
        for TupleColumn { relation, .. } in conjunct.columns() {
            let Some(at) = relation.checked_sub(1) else { continue };
            if !steps.get(at).is_some_and(|step| matches!(step.mode, Mode::Inner | Mode::Left)) {
                return Err(invalid("A tuple predicate names a relation that emits its rows"));
            }
            let pos = step_pos.get(at).copied().flatten()
                .ok_or_else(|| invalid("A tuple predicate names a relation the join runs"))?;
            ready = ready.max(pos + 1);
        }
        if conjunct.is_fallible() {
            pin_to_final = true;
        }
        let stage = if pin_to_final { final_stage } else { ready.max(min_stage) };
        stages.get_mut(stage).ok_or_else(|| invalid("A tuple predicate names a relation the join runs"))?.push(conjunct);
    }
    Ok(stages.into_iter().map(TuplePredicate::All).collect())
}

/// A relation's disclosed row under its tuple names.
pub fn qualified(relation: usize, row: JoinedRow) -> JoinedRow {
    row.into_iter().map(|(field, value)| (column(relation, &field), value)).collect()
}

/// The bytes `row` holds once [`qualified`] names it, known before a name is built.
fn qualified_bytes(relation: usize, row: &JoinedRow) -> usize {
    fields_bytes(row).saturating_add(row.len().saturating_mul(column(relation, "").len()))
}

/// One bounded window of composed tuples. Its bytes stay charged until [`Self::release`]. A field the tuple does not
/// hold, as under an unmatched left partner, is null.
#[derive(Debug)]
pub struct Tuples {
    rows: Vec<JoinedRow>,
    /// Bit `r` is set iff relation `r` matched (is present) in this tuple.
    present: Vec<u8>,
    held: u64,
}

impl Tuples {
    /// The base relation's admitted window.
    pub fn base(rows: Vec<JoinedRow>, budget: &mut impl Admission) -> Result<Self> {
        if rows.len() > SIDE_LIMIT {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid composed join window"));
        }
        let slot_size = u64::try_from(size_of::<JoinedRow>())
            .map_err(|_| exhausted())?;
        let held = rows.iter().try_fold(0u64, |bytes, row| {
            let qualified = u64::try_from(qualified_bytes(0, row))
                .map_err(|_| exhausted())?;
            checked_add_bytes(checked_add_bytes(bytes, slot_size)?, qualified)
        })?;
        budget.charge(held)?;
        let count = rows.len();
        Ok(Self { rows: rows.into_iter().map(|row| qualified(0, row)).collect(), present: vec![1u8; count], held })
    }

    /// The tuples that pass one of [`stages`], in their order. The others' fields are returned, and
    /// their slots stay charged with the window's allocation.
    pub fn retain(self, predicate: &TuplePredicate<TupleColumn>, budget: &mut impl Admission) -> Self {
        if predicate.is_trivial() {
            return self;
        }
        let predicate = predicate.clone().map(&|named: TupleColumn| column(named.relation, &named.field));
        let mut dropped = 0u64;
        let mut kept_rows = Vec::with_capacity(self.rows.len());
        let mut kept_present = Vec::with_capacity(self.present.len());
        for (row, mask) in self.rows.into_iter().zip(self.present) {
            if predicate.holds(&|name: &String| row.get(name).unwrap_or(&NULL)) {
                kept_rows.push(row);
                kept_present.push(mask);
            } else {
                dropped = dropped.saturating_add(fields_bytes(&row) as u64);
            }
        }
        let held = self.held.saturating_sub(dropped);
        budget.release(dropped);
        Self { rows: kept_rows, present: kept_present, held }
    }

    /// Like [`Self::retain`], propagating checked scalar expression errors and releasing the window on refusal.
    pub fn retain_checked(self, predicate: &TuplePredicate<TupleColumn>, budget: &mut impl Admission) -> Result<Self> {
        if predicate.is_trivial() {
            return Ok(self);
        }
        let predicate = predicate.clone().map(&|named: TupleColumn| column(named.relation, &named.field));
        let mut dropped = 0u64;
        let mut kept_rows = Vec::with_capacity(self.rows.len());
        let mut kept_present = Vec::with_capacity(self.present.len());
        for (row, mask) in self.rows.into_iter().zip(self.present) {
            let kept = match predicate.holds_checked(&|name: &String| row.get(name).unwrap_or(&NULL)) {
                Ok(kept) => kept,
                Err(error) => {
                    budget.release(self.held);
                    return Err(error.into_anomaly());
                }
            };
            if kept {
                kept_rows.push(row);
                kept_present.push(mask);
            } else {
                dropped = dropped.saturating_add(fields_bytes(&row) as u64);
            }
        }
        let held = self.held.saturating_sub(dropped);
        budget.release(dropped);
        Ok(Self { rows: kept_rows, present: kept_present, held })
    }

    /// Each tuple's value of `relation`'s `field`, a null or missing one as `None`, which matches nothing. The copies
    /// are charged with the window.
    pub fn keys(&mut self, relation: usize, field: &str, budget: &mut impl Admission) -> Result<Vec<Option<Value>>> {
        let name = column(relation, field);
        let keys = || self.rows.iter().map(|row| row.get(&name).filter(|value| !value.is_null()));
        let bytes = keys().try_fold(0u64, |bytes, key| {
            let one = u64::try_from(key.map_or(size_of::<Option<Value>>(), Value::held_bytes))
                .map_err(|_| exhausted())?;
            checked_add_bytes(bytes, one)
        })?;
        let next_held = checked_add_bytes(self.held, bytes)?;
        budget.charge(bytes)?;
        let copied = keys().map(Option::<&Value>::cloned).collect();
        self.held = next_held;
        Ok(copied)
    }

    /// Evaluate composite or computed left key expressions under `equality` for every tuple.
    /// When `require_present` names a relation that was absent in a tuple (an unmatched left partner),
    /// that tuple produces `None` even under [`KeyEquality::Exact`]. Key bytes are charged with the window.
    pub fn keys_by(
        &mut self, exprs: &[ScalarExpr<TupleColumn>], equality: KeyEquality, require_present: Option<usize>,
        budget: &mut impl Admission,
    ) -> Result<Vec<Option<JoinKey>>> {
        if !(1..=MAX_JOIN_KEYS).contains(&exprs.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "A join key names 1 to 8 fields"));
        }
        let mut mapped = Vec::with_capacity(exprs.len());
        for expr in exprs {
            expr.check().map_err(ScalarError::into_anomaly)?;
            mapped.push(expr.clone().map(&|named: TupleColumn| column(named.relation, &named.field)));
        }
        let none_slot_bytes = u64::try_from(size_of::<Option<JoinKey>>())
            .map_err(|_| exhausted())?;
        let mut keys = Vec::with_capacity(self.rows.len());
        let mut bytes = 0u64;
        for (row, &mask) in self.rows.iter().zip(&self.present) {
            if let Some(parent) = require_present
                && (parent >= 8 || (mask & (1u8 << parent)) == 0)
            {
                let next_bytes = match checked_add_bytes(bytes, none_slot_bytes) {
                    Ok(next) => next,
                    Err(error) => {
                        budget.release(bytes);
                        return Err(error);
                    }
                };
                if let Err(error) = budget.charge(none_slot_bytes) {
                    budget.release(bytes);
                    return Err(error);
                }
                bytes = next_bytes;
                keys.push(None);
                continue;
            }
            let values: Vec<Value> = match mapped
                .iter()
                .map(|expr| expr.eval(&|name: &String| row.get(name).unwrap_or(&NULL)).map_err(ScalarError::into_anomaly))
                .collect::<Result<_>>()
            {
                Ok(values) => values,
                Err(error) => {
                    budget.release(bytes);
                    return Err(error);
                }
            };
            let key = match key_of(values, equality) {
                Ok(key) => key,
                Err(error) => {
                    budget.release(bytes);
                    return Err(error);
                }
            };
            let slot_bytes = match u64::try_from(key.as_ref().map_or(size_of::<Option<JoinKey>>(), JoinKey::held_bytes)) {
                Ok(slot) => slot,
                Err(_) => {
                    budget.release(bytes);
                    return Err(exhausted());
                }
            };
            let next_bytes = match checked_add_bytes(bytes, slot_bytes) {
                Ok(next) => next,
                Err(error) => {
                    budget.release(bytes);
                    return Err(error);
                }
            };
            if let Err(error) = budget.charge(slot_bytes) {
                budget.release(bytes);
                return Err(error);
            }
            bytes = next_bytes;
            keys.push(key);
        }
        self.held = match checked_add_bytes(self.held, bytes) {
            Ok(total) => total,
            Err(error) => {
                budget.release(bytes);
                return Err(error);
            }
        };
        Ok(keys)
    }

    /// The tuples of `pairs`, in their order: each names an input tuple and its partner's row in `relation`, if any.
    /// Every byte is charged before a tuple is copied, and a refusal charges nothing.
    pub fn extend(
        &self, relation: usize, pairs: Vec<(usize, Option<JoinedRow>)>, budget: &mut impl Admission,
    ) -> Result<Self> {
        if pairs.len() > SIDE_LIMIT || pairs.iter().any(|(left, _)| *left >= self.rows.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid composed join window"));
        }
        let slot_size = u64::try_from(size_of::<JoinedRow>())
            .map_err(|_| exhausted())?;
        let bytes = pairs.iter().try_fold(0u64, |bytes, (left, right)| {
            let left_bytes = checked_fields_bytes(entry(&self.rows, *left)?)?;
            let right_bytes = match right.as_ref() {
                Some(row) => u64::try_from(qualified_bytes(relation, row))
                    .map_err(|_| exhausted())?,
                None => 0,
            };
            checked_add_bytes(checked_add_bytes(checked_add_bytes(bytes, slot_size)?, left_bytes)?, right_bytes)
        })?;
        budget.charge(bytes)?;
        let mut rows = Vec::with_capacity(pairs.len());
        let mut present = Vec::with_capacity(pairs.len());
        for (left, right) in pairs {
            let mut mask = *entry(&self.present, left)?;
            if right.is_some() && relation < 8 {
                mask |= 1u8 << relation;
            }
            let mut tuple = entry(&self.rows, left)?.clone();
            tuple.extend(right.into_iter().flat_map(|row| qualified(relation, row)));
            rows.push(tuple);
            present.push(mask);
        }
        Ok(Self { rows, present, held: bytes })
    }

    /// Like [`Self::extend`], borrowing right rows (for example from a
    /// [`MaterializedRight`](super::equijoin::MaterializedRight)) so callers avoid
    /// cloning an intermediate right-row vector before charging the composed window.
    pub fn extend_refs(
        &self, relation: usize, pairs: &[(usize, Option<&JoinedRow>)], budget: &mut impl Admission,
    ) -> Result<Self> {
        if pairs.len() > SIDE_LIMIT || pairs.iter().any(|(left, _)| *left >= self.rows.len()) {
            return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid composed join window"));
        }
        let slot_size = u64::try_from(size_of::<JoinedRow>())
            .map_err(|_| exhausted())?;
        let bytes = pairs.iter().try_fold(0u64, |bytes, (left, right)| {
            let left_bytes = checked_fields_bytes(entry(&self.rows, *left)?)?;
            let right_bytes = match right {
                Some(row) => u64::try_from(qualified_bytes(relation, row))
                    .map_err(|_| exhausted())?,
                None => 0,
            };
            checked_add_bytes(checked_add_bytes(checked_add_bytes(bytes, slot_size)?, left_bytes)?, right_bytes)
        })?;
        budget.charge(bytes)?;
        let mut rows = Vec::with_capacity(pairs.len());
        let mut present = Vec::with_capacity(pairs.len());
        for &(left, right) in pairs {
            let mut mask = *entry(&self.present, left)?;
            if right.is_some() && relation < 8 {
                mask |= 1u8 << relation;
            }
            let mut tuple = entry(&self.rows, left)?.clone();
            if let Some(row) = right {
                for (field, value) in row {
                    tuple.insert(column(relation, field), value.clone());
                }
            }
            rows.push(tuple);
            present.push(mask);
        }
        Ok(Self { rows, present, held: bytes })
    }

    pub fn rows(&self) -> &[JoinedRow] {
        &self.rows
    }

    /// Whether relation `relation` matched (is present) in tuple `slot`.
    pub fn is_present(&self, slot: usize, relation: usize) -> bool {
        relation < 8 && self.present.get(slot).is_some_and(|&mask| (mask & (1u8 << relation)) != 0)
    }

    /// Consume the window, release its charged bytes, and return its qualified rows for handoff.
    pub fn into_rows(self, budget: &mut impl Admission) -> Vec<JoinedRow> {
        budget.release(self.held);
        self.rows
    }

    /// Drop the window and return its bytes.
    pub fn release(self, budget: &mut impl Admission) {
        budget.release(self.held);
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_RELATIONSHIPS, Relationship, TupleColumn, Tuples, column, order, stages};
    use crate::{
        filter::Compare,
        model::Value,
        planning::JOIN_SCRATCH_BYTES,
        query::{
            Group,
            equijoin::{Column, Fold, JoinReduction, JoinedGroup, JoinedMeasure, JoinedRow, Mode, Resume, SIDE_LIMIT, Side, page},
            tuple_predicate::{Operand, TuplePredicate},
        },
        read::Admission,
        workspace::{Workspace, fields_bytes},
    };
    use std::collections::BTreeMap;

    fn related(from: usize, mode: Mode, unique: bool) -> Relationship {
        Relationship { from, mode, unique }
    }

    #[test]
    fn reducing_relationships_run_first_and_fan_out_waits() {
        // A fan-out, then a kept lookup, then a reducing lookup, all from the base.
        let star = [related(0, Mode::Inner, false), related(0, Mode::Left, true), related(0, Mode::Inner, true), related(0, Mode::Anti, false)];
        assert_eq!(order(&star).unwrap(), [2, 3, 1, 0]);
        // A chain has one order, whatever each step costs.
        let chain = [related(0, Mode::Left, false), related(1, Mode::Inner, true), related(2, Mode::Semi, false)];
        assert_eq!(order(&chain).unwrap(), [0, 1, 2]);
        // A dependent of the fan-out waits for it, an independent one does not.
        let tree = [related(0, Mode::Inner, false), related(1, Mode::Inner, true), related(0, Mode::Semi, true)];
        assert_eq!(order(&tree).unwrap(), [2, 0, 1]);
    }

    #[test]
    fn a_relationship_reads_only_an_earlier_relation_that_emits_its_rows() {
        assert!(order(&[]).is_err());
        assert!(order(&[related(1, Mode::Inner, true)]).is_err());
        assert!(order(&[related(0, Mode::Semi, true), related(1, Mode::Inner, true)]).is_err());
        assert!(order(&[related(0, Mode::Anti, true), related(1, Mode::Inner, true)]).is_err());
        assert!(order(&[related(usize::MAX, Mode::Inner, true)]).is_err());
        assert!(order(&vec![related(0, Mode::Semi, true); MAX_RELATIONSHIPS]).is_ok());
        assert!(order(&vec![related(0, Mode::Semi, true); MAX_RELATIONSHIPS + 1]).is_err());
    }

    fn row(fields: &[(&str, Value)]) -> JoinedRow {
        fields.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect()
    }

    fn text(value: &str) -> Value {
        Value::Utf8(value.to_owned())
    }

    /// A right relation sorted by its key: the relationship, its left field and its rows.
    struct Right {
        relationship: Relationship,
        left: &'static str,
        rows: Vec<JoinedRow>,
    }

    fn fold(base: &[JoinedRow], rights: &[Right], run: &[usize], by: &[(usize, &str)], sum: (usize, &str), size: usize) -> Vec<Group> {
        let budget = &mut Workspace::default();
        let key = |row: &JoinedRow| row.get("key").filter(|key| !key.is_null()).cloned();
        let (&last, composed) = run.split_last().unwrap();
        let side = |relation: usize, field: &str| if relation == last + 1 {
            Column { side: Side::Right, name: field.to_owned() }
        } else {
            Column { side: Side::Left, name: column(relation, field) }
        };
        let dimensions: Vec<_> = by.iter().map(|(relation, field)| side(*relation, field)).collect();
        let measures = [JoinedMeasure::Count, JoinedMeasure::Sum(side(sum.0, sum.1))];
        let mut reduction = JoinReduction::new(rights[last].relationship.mode, JoinedGroup { by: &dimensions, measures: &measures }, SIDE_LIMIT).unwrap();
        let mut windows = vec![Tuples::base(base.to_vec(), budget).unwrap()];
        for &at in composed {
            let Right { relationship, left, rows } = &rights[at];
            let right_keys: Vec<_> = rows.iter().map(key).collect();
            let mut next = Vec::new();
            for mut window in windows {
                let keys = window.keys(relationship.from, left, budget).unwrap();
                let mut from = Some(Resume::default());
                while let Some(resume) = from {
                    let page = page(relationship.mode, &keys, &right_keys, resume, size, JOIN_SCRATCH_BYTES).unwrap();
                    let pairs = page.pairs.iter().map(|pair| (pair.left, pair.right.map(|right| rows[right].clone()))).collect();
                    next.push(window.extend(at + 1, pairs, budget).unwrap());
                    from = page.resume;
                }
                window.release(budget);
            }
            windows = next;
        }
        let Right { relationship, left, rows } = &rights[last];
        let right_keys: Vec<_> = rows.iter().map(key).collect();
        for mut window in windows {
            let keys = window.keys(relationship.from, left, budget).unwrap();
            let tuples: Vec<_> = window.rows().iter().collect();
            assert!(matches!(reduction.window((&keys, &tuples), (&right_keys, rows), JOIN_SCRATCH_BYTES, budget).unwrap(), Fold::Folded(_)));
            drop(tuples);
            window.release(budget);
        }
        reduction.finish()
    }

    /// Orders to customers to regions: a null key, a dangling customer, a customer without a region and a dangling
    /// region under each mode of both steps, folded whole and in windows of two pairs.
    #[test]
    fn a_chain_folds_the_groups_of_its_nested_loops() {
        let orders: Vec<_> = [Some("c1"), Some("c2"), None, Some("gone"), Some("c3"), Some("c1"), Some("c4")].iter().enumerate()
            .map(|(at, customer)| row(&[("customer", customer.map_or(Value::Null, text)), ("cents", Value::Int64(1 << at))])).collect();
        let customers = vec![
            row(&[("key", text("c1")), ("region", Value::Int64(1))]), row(&[("key", text("c2")), ("region", Value::Null)]),
            row(&[("key", text("c3")), ("region", Value::Int64(2))]), row(&[("key", text("c4")), ("region", Value::Int64(9))]),
        ];
        let regions = vec![
            row(&[("key", Value::Int64(1)), ("name", text("north"))]), row(&[("key", Value::Int64(2)), ("name", text("south"))]),
        ];
        let partner = |rows: &[JoinedRow], key: Option<&Value>| key.filter(|key| !key.is_null())
            .and_then(|key| rows.iter().find(|row| row.get("key") == Some(key)).cloned());
        for customer_mode in [Mode::Inner, Mode::Left] {
            for region_mode in [Mode::Inner, Mode::Left] {
                let mut expected: BTreeMap<Value, (i64, i64)> = BTreeMap::new();
                for order in &orders {
                    let customer = partner(&customers, order.get("customer"));
                    if customer.is_none() && customer_mode == Mode::Inner { continue }
                    let region = partner(&regions, customer.as_ref().and_then(|customer| customer.get("region")));
                    if region.is_none() && region_mode == Mode::Inner { continue }
                    let Some(Value::Int64(cents)) = order.get("cents") else { unreachable!() };
                    let name = region.and_then(|region| region.get("name").cloned()).unwrap_or(Value::Null);
                    let group = expected.entry(name).or_default();
                    *group = (group.0 + 1, group.1 + cents);
                }
                let rights = [
                    Right { relationship: related(0, customer_mode, true), left: "customer", rows: customers.clone() },
                    Right { relationship: related(1, region_mode, true), left: "region", rows: regions.clone() },
                ];
                for size in [2, SIDE_LIMIT] {
                    let groups = fold(&orders, &rights, &[0, 1], &[(2, "name")], (0, "cents"), size);
                    let expected: Vec<_> = expected.iter().map(|(name, (pairs, cents))| Group {
                        key: vec![name.clone()], measures: vec![Value::Int64(*pairs), Value::Int64(*cents)],
                    }).collect();
                    assert_eq!(groups, expected, "{customer_mode:?} {region_mode:?} {size}");
                }
            }
        }
    }

    /// Two fan-outs and a semi join over one base: all six orders fold the same groups, and so does the planned one.
    #[test]
    fn independent_relationships_commute() {
        let base: Vec<_> = (0..6).map(|at| row(&[("a", Value::Int64(at % 3)), ("b", Value::Int64(at % 2)), ("c", Value::Int64(at))])).collect();
        let keyed = |keys: &[i64], field: &str| keys.iter().enumerate()
            .map(|(at, key)| row(&[("key", Value::Int64(*key)), (field, Value::Int64(at as i64 % 2))])).collect::<Vec<_>>();
        for (first, second) in [(Mode::Inner, Mode::Inner), (Mode::Left, Mode::Inner), (Mode::Left, Mode::Left)] {
            let rights = [
                Right { relationship: related(0, first, false), left: "a", rows: keyed(&[0, 0, 0, 1], "x") },
                Right { relationship: related(0, second, false), left: "b", rows: keyed(&[0, 0, 1], "y") },
                Right { relationship: related(0, Mode::Semi, false), left: "c", rows: keyed(&[0, 1, 1, 2, 4, 5], "z") },
            ];
            let groups = |run: &[usize]| fold(&base, &rights, run, &[(0, "a"), (1, "x")], (2, "y"), 3);
            let planned = order(&rights.iter().map(|right| right.relationship).collect::<Vec<_>>()).unwrap();
            assert_eq!(planned, [2, 0, 1]);
            let expected = groups(&planned);
            for run in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
                assert_eq!(groups(&run), expected, "{run:?}");
            }
        }
    }

    #[test]
    fn composed_windows_charge_before_copying_and_return_their_bytes() {
        let wide = text(&"w".repeat(1000));
        let budget = &mut Workspace::new(64 << 10);
        let window = Tuples::base(vec![row(&[("wide", wide)])], budget).unwrap();
        let held = budget.charged();
        assert!(held > 1000);
        // Fan-out repeats the left bytes, so it refuses on them and holds nothing more.
        assert!(window.extend(1, vec![(0, None); SIDE_LIMIT], budget).is_err());
        assert_eq!(budget.charged(), held);
        let doubled = window.extend(1, vec![(0, None); 2], budget).unwrap();
        assert_eq!(budget.charged(), 3 * held);
        doubled.release(budget);
        window.release(budget);
        assert_eq!(budget.charged(), 0);
        assert!(Tuples::base(vec![JoinedRow::new(); SIDE_LIMIT + 1], budget).is_err());
        let window = Tuples::base(vec![JoinedRow::new()], budget).unwrap();
        assert!(window.extend(1, vec![(1, None)], budget).is_err());
    }

    fn equals(relation: usize, field: &str, value: Value) -> TuplePredicate<TupleColumn> {
        TuplePredicate::Compare { left: TupleColumn { relation, field: field.to_owned() }, op: Compare::Eq, right: Operand::Value(value) }
    }

    #[test]
    fn a_conjunct_runs_once_its_relations_are_composed() {
        let relationships = [related(0, Mode::Left, false), related(0, Mode::Inner, true), related(0, Mode::Semi, true)];
        let run = [2, 1, 0];
        let across = TuplePredicate::Compare {
            left: TupleColumn { relation: 2, field: "a".to_owned() }, op: Compare::Lt,
            right: Operand::Column(TupleColumn { relation: 1, field: "a".to_owned() }),
        };
        let conjuncts = [equals(0, "a", Value::Null), equals(2, "a", Value::Null), across.clone()];
        let staged = stages(TuplePredicate::All(conjuncts.to_vec()), &relationships, &run).unwrap();
        assert_eq!(staged, [
            TuplePredicate::All(vec![conjuncts[0].clone()]), TuplePredicate::All(vec![]),
            TuplePredicate::All(vec![conjuncts[1].clone()]), TuplePredicate::All(vec![across]),
        ]);
        // A disjunction is one conjunct: it waits for every relation it names.
        let any = TuplePredicate::Any(conjuncts[..2].to_vec());
        assert_eq!(stages(any.clone(), &relationships, &run).unwrap()[2], TuplePredicate::All(vec![any]));
        // A semi relation emits nothing, and relation 4 does not exist.
        for relation in [3, 4] {
            assert!(stages(equals(relation, "a", Value::Null), &relationships, &run).is_err());
        }
    }

    #[test]
    fn a_retained_window_returns_the_bytes_it_drops() {
        let budget = &mut Workspace::default();
        let window = Tuples::base(vec![row(&[("a", Value::Int64(1))]), row(&[("a", Value::Int64(2))])], budget).unwrap();
        let held = budget.charged();
        let window = window.extend(1, vec![(0, None), (1, Some(row(&[("x", text("kept"))])))], budget).unwrap();
        // The unmatched partner reads as null.
        let window = window.retain(&equals(1, "x", Value::Null), budget);
        assert_eq!(window.rows(), [row(&[("0.a", Value::Int64(1))])]);
        assert!(budget.charged() < 2 * held);
        window.release(budget);
        assert_eq!(budget.charged(), held);
    }

    /// The charge made before the names are built is what the named tuples hold.
    #[test]
    fn a_window_charges_the_names_it_will_build() {
        let budget = &mut Workspace::default();
        let held = |window: &Tuples| window.rows().iter().map(|row| (size_of::<JoinedRow>() + fields_bytes(row)) as u64).sum::<u64>();
        let window = Tuples::base(vec![row(&[("a", text("left")), ("b", Value::Null)]), JoinedRow::new()], budget).unwrap();
        assert_eq!(budget.charged(), held(&window));
        let right = row(&[("a", text("right"))]);
        let extended = window.extend(7, vec![(0, Some(right.clone())), (1, None)], budget).unwrap();
        assert_eq!(budget.charged(), held(&window) + held(&extended));

        // The exact limit answers, and one byte less refuses with nothing charged.
        let exact = budget.charged();
        for (limit, answers) in [(exact, true), (exact - 1, false)] {
            let budget = &mut Workspace::new(limit);
            budget.charge(held(&window)).unwrap();
            assert_eq!(window.extend(7, vec![(0, Some(right.clone())), (1, None)], budget).is_ok(), answers);
            assert_eq!(budget.charged(), if answers { exact } else { held(&window) });
        }
    }

    /// Two relations that declare one field name keep both values.
    #[test]
    fn relations_keep_their_own_fields() {
        let budget = &mut Workspace::default();
        let window = Tuples::base(vec![row(&[("name", text("order"))])], budget).unwrap();
        let mut window = window.extend(1, vec![(0, Some(row(&[("name", text("customer"))]))), (0, None)], budget).unwrap();
        assert_eq!(window.rows()[0][&column(0, "name")], text("order"));
        assert_eq!(window.keys(1, "name", budget).unwrap(), [Some(text("customer")), None]);
        assert_eq!(window.keys(0, "name", budget).unwrap(), [Some(text("order")), Some(text("order"))]);
    }

    #[test]
    fn multi_parent_dag_and_presence_guarded_exact_keys() {
        use super::{DagRelationship, order_dag};
        use crate::query::{
            equijoin::{JoinKey, KeyEquality},
            tuple_expr::{ScalarExpr, ScalarOp},
        };

        // Relationship 0 fans out from base; relationship 1 reads from base (unique);
        // relationship 2 takes a composite key from BOTH relation 1 and relation 2 (relations 0 and 1).
        let dag = [
            DagRelationship { parents: vec![0], mode: Mode::Inner, unique: false },
            DagRelationship { parents: vec![0], mode: Mode::Inner, unique: true },
            DagRelationship { parents: vec![1, 2], mode: Mode::Left, unique: true },
        ];
        assert_eq!(order_dag(&dag).unwrap(), [1, 0, 2]);

        let budget = &mut Workspace::default();
        let base = Tuples::base(vec![row(&[("a", Value::Int64(1))]), row(&[("a", Value::Int64(2))])], budget).unwrap();
        // Slot 0 matched relation 1 with null field b; slot 1 had no partner in relation 1.
        let mut extended = base
            .extend(1, vec![(0, Some(row(&[("b", Value::Null)]))), (1, None)], budget)
            .unwrap();
        assert!(extended.is_present(0, 1));
        assert!(!extended.is_present(1, 1));

        let exprs = [
            ScalarExpr::Column(TupleColumn { relation: 0, field: "a".into() }),
            ScalarExpr::Column(TupleColumn { relation: 1, field: "b".into() }),
        ];
        // Unguarded exact keys keep both slots (slot 1 has null from unmatched partner).
        let unguarded = extended.keys_by(&exprs, KeyEquality::Exact, None, budget).unwrap();
        assert_eq!(
            unguarded,
            [
                Some(JoinKey(vec![Value::Int64(1), Value::Null])),
                Some(JoinKey(vec![Value::Int64(2), Value::Null])),
            ]
        );
        // Presence-guarded exact keys yield None when relation 1 was absent, preventing phantom null matches.
        let guarded = extended.keys_by(&exprs, KeyEquality::Exact, Some(1), budget).unwrap();
        assert_eq!(guarded, [Some(JoinKey(vec![Value::Int64(1), Value::Null])), None]);

        // retain_checked propagates checked overflow and releases the window's bytes on error.
        let overflow = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![ScalarExpr::Literal(Value::Int64(i64::MAX)), ScalarExpr::Literal(Value::Int64(1))],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        let before_base = budget.charged();
        let err = extended.retain_checked(&overflow, budget);
        assert!(err.is_err());
        assert!(budget.charged() < before_base);
        base.release(budget);
        assert_eq!(budget.charged(), 0);
    }

    fn fold_with_matching(
        base: &[JoinedRow],
        rights: &[Right],
        run: &[usize],
        by: &[(usize, &str)],
        matching: TuplePredicate<TupleColumn>,
    ) -> crate::query::join_chain::Result<Vec<Group>> {
        let budget = &mut Workspace::default();
        let key = |row: &JoinedRow| row.get("key").filter(|key| !key.is_null()).cloned();
        let steps: Vec<super::StageStep> = rights
            .iter()
            .map(|r| super::StageStep { mode: r.relationship.mode, fallible_eval: false })
            .collect();
        let mut staged = super::stages_for_steps(matching, &steps, run)?;
        let (&last, composed) = run.split_last().unwrap();
        let side = |relation: usize, field: &str| {
            if relation == last + 1 {
                Column { side: Side::Right, name: field.to_owned() }
            } else {
                Column { side: Side::Left, name: column(relation, field) }
            }
        };
        let paired = staged.pop().unwrap().map(&|col: TupleColumn| side(col.relation, &col.field));
        let dimensions: Vec<_> = by.iter().map(|(relation, field)| side(*relation, field)).collect();
        let measures = [JoinedMeasure::Count];
        let mut reduction = JoinReduction::new(
            rights[last].relationship.mode,
            JoinedGroup { by: &dimensions, measures: &measures },
            SIDE_LIMIT,
        )?
        .matching(paired)?;
        let base_window = Tuples::base(base.to_vec(), budget)?.retain_checked(&staged[0], budget)?;
        let mut windows = if base_window.rows().is_empty() {
            base_window.release(budget);
            Vec::new()
        } else {
            vec![base_window]
        };
        for (depth, &at) in composed.iter().enumerate() {
            let Right { relationship, left, rows } = &rights[at];
            let right_keys: Vec<_> = rows.iter().map(key).collect();
            let mut next: Vec<Tuples> = Vec::new();
            for mut window in windows {
                let keys = window.keys(relationship.from, left, budget)?;
                let mut from = Some(Resume::default());
                while let Some(resume) = from {
                    let page = page(relationship.mode, &keys, &right_keys, resume, SIDE_LIMIT, JOIN_SCRATCH_BYTES)?;
                    let pairs = page
                        .pairs
                        .iter()
                        .map(|pair| (pair.left, pair.right.map(|right| rows[right].clone())))
                        .collect();
                    let extended = match window
                        .extend(at + 1, pairs, budget)
                        .and_then(|tuples| tuples.retain_checked(&staged[depth + 1], budget))
                    {
                        Ok(tuples) => tuples,
                        Err(err) => {
                            window.release(budget);
                            for pending in next {
                                pending.release(budget);
                            }
                            reduction.release(budget);
                            return Err(err);
                        }
                    };
                    if extended.rows().is_empty() {
                        extended.release(budget);
                    } else {
                        next.push(extended);
                    }
                    from = page.resume;
                }
                window.release(budget);
            }
            windows = next;
        }
        let Right { relationship, left, rows } = &rights[last];
        let right_keys: Vec<_> = rows.iter().map(key).collect();
        let mut iter = windows.into_iter();
        while let Some(mut window) = iter.next() {
            let keys = window.keys(relationship.from, left, budget)?;
            let tuples: Vec<_> = window.rows().iter().collect();
            let folded = reduction.window((&keys, &tuples), (&right_keys, rows), JOIN_SCRATCH_BYTES, budget);
            drop(tuples);
            window.release(budget);
            if let Err(err) = folded {
                for pending in iter {
                    pending.release(budget);
                }
                reduction.release(budget);
                return Err(err);
            }
        }
        let groups = reduction.finish_releasing(budget);
        if groups.is_empty() {
            assert_eq!(budget.charged(), 0);
        }
        Ok(groups)
    }

    #[test]
    fn fallible_post_join_predicate_waits_for_surviving_tuples_and_preserves_conjunction_order() {
        use super::{StageStep, stages_for_steps};
        use crate::{
            errors::{SCALAR_INEXACT, SCALAR_OVERFLOW},
            query::tuple_expr::{CaseBranch, CheckedDecimalCast, ScalarExpr, ScalarOp},
        };

        let overflow_customer = TuplePredicate::Expr(ScalarExpr::Apply {
            op: ScalarOp::Gt,
            args: vec![
                ScalarExpr::Apply {
                    op: ScalarOp::Add,
                    args: vec![
                        ScalarExpr::Column(TupleColumn { relation: 1, field: "points".into() }),
                        ScalarExpr::Literal(Value::Int64(1)),
                    ],
                },
                ScalarExpr::Literal(Value::Int64(0)),
            ],
        });
        let order_active = equals(0, "active", Value::Bool(true));
        let item_ready = equals(2, "ready", Value::Bool(true));
        let inner_steps = [
            StageStep { mode: Mode::Inner, fallible_eval: false },
            StageStep { mode: Mode::Inner, fallible_eval: false },
        ];

        // 1. Safe leading conjunct pushes early; fallible conjunct pins itself and every later
        //    conjunct (even safe ones) to the final stage in exact left-to-right order.
        let earlier_safe = TuplePredicate::All(vec![order_active.clone(), overflow_customer.clone()]);
        assert_eq!(
            stages_for_steps(earlier_safe.clone(), &inner_steps, &[0, 1]).unwrap(),
            [
                TuplePredicate::All(vec![order_active.clone()]),
                TuplePredicate::All(vec![]),
                TuplePredicate::All(vec![overflow_customer.clone()]),
            ]
        );
        assert_eq!(
            stages_for_steps(earlier_safe, &inner_steps, &[1, 0]).unwrap(),
            [
                TuplePredicate::All(vec![order_active.clone()]),
                TuplePredicate::All(vec![]),
                TuplePredicate::All(vec![overflow_customer.clone()]),
            ]
        );

        let later_safe = TuplePredicate::All(vec![overflow_customer.clone(), order_active.clone(), item_ready.clone()]);
        for run in [[0, 1], [1, 0]] {
            assert_eq!(
                stages_for_steps(later_safe.clone(), &inner_steps, &run).unwrap(),
                [
                    TuplePredicate::All(vec![]),
                    TuplePredicate::All(vec![]),
                    TuplePredicate::All(vec![overflow_customer.clone(), order_active.clone(), item_ready.clone()]),
                ]
            );
        }

        // 2. A fallible join step clamps even safe post-join conjuncts after that step.
        let fallible_step_0 = [
            StageStep { mode: Mode::Inner, fallible_eval: true },
            StageStep { mode: Mode::Inner, fallible_eval: false },
        ];
        assert_eq!(
            stages_for_steps(order_active.clone(), &fallible_step_0, &[0, 1]).unwrap(),
            [
                TuplePredicate::All(vec![]),
                TuplePredicate::All(vec![order_active.clone()]),
                TuplePredicate::All(vec![]),
            ]
        );
        // Invalid run permutations refuse cleanly.
        assert!(stages_for_steps(TuplePredicate::All(vec![]), &inner_steps, &[0]).is_err());
        assert!(stages_for_steps(TuplePredicate::All(vec![]), &inner_steps, &[0, 0]).is_err());
        assert!(stages_for_steps(TuplePredicate::All(vec![]), &inner_steps, &[0, 2]).is_err());

        // 3. Canonical counterexample (P01-1): customer.points = i64::MAX, matching customer,
        //    NO matching item -> Ok([]) under BOTH [0, 1] and [1, 0].
        //    Positive control (matching item) -> SCALAR_OVERFLOW under BOTH [0, 1] and [1, 0].
        let orders = vec![row(&[
            ("customer", text("c1")),
            ("sku", text("s1")),
            ("active", Value::Bool(false)),
            ("limit", Value::Int64(i64::MAX)),
        ])];
        let customers = vec![row(&[
            ("key", text("c1")),
            ("points", Value::Int64(i64::MAX)),
            ("tier", text("risky")),
            ("raw_dec", Value::Decimal { scale: 3, unscaled: 12345 }),
        ])];
        let no_items: Vec<JoinedRow> = Vec::new();
        let matching_items = vec![row(&[("key", text("s1")), ("ready", Value::Bool(true))])];

        let rights_no_item = [
            Right { relationship: related(0, Mode::Inner, true), left: "customer", rows: customers.clone() },
            Right { relationship: related(0, Mode::Inner, true), left: "sku", rows: no_items.clone() },
        ];
        let rights_with_item = [
            Right { relationship: related(0, Mode::Inner, true), left: "customer", rows: customers.clone() },
            Right { relationship: related(0, Mode::Inner, true), left: "sku", rows: matching_items.clone() },
        ];

        for run in [[0, 1], [1, 0]] {
            assert_eq!(
                fold_with_matching(&orders, &rights_no_item, &run, &[(0, "customer")], overflow_customer.clone()).unwrap(),
                vec![],
                "eliminated tuple must never overflow under {run:?}"
            );
            let err = fold_with_matching(&orders, &rights_with_item, &run, &[(0, "customer")], overflow_customer.clone())
                .unwrap_err();
            assert_eq!(err.code, SCALAR_OVERFLOW, "surviving tuple must overflow under {run:?}");
        }

        // 4. Earlier false conjunct short-circuits vs later false conjunct does NOT overtake overflow (P01-2).
        for run in [[0, 1], [1, 0]] {
            assert_eq!(
                fold_with_matching(
                    &orders,
                    &rights_with_item,
                    &run,
                    &[(0, "customer")],
                    TuplePredicate::All(vec![order_active.clone(), overflow_customer.clone()]),
                )
                .unwrap(),
                vec![],
                "earlier safe false conjunct must short-circuit overflow under {run:?}"
            );
            let err = fold_with_matching(
                &orders,
                &rights_with_item,
                &run,
                &[(0, "customer")],
                TuplePredicate::All(vec![overflow_customer.clone(), order_active.clone()]),
            )
            .unwrap_err();
            assert_eq!(err.code, SCALAR_OVERFLOW, "later safe false conjunct must not overtake overflow under {run:?}");
        }

        // 5. Nested CASE + checked CastDecimal inexactness (P01-3).
        let nested_case_cast = TuplePredicate::Expr(ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: ScalarExpr::Apply {
                    op: ScalarOp::Eq,
                    args: vec![
                        ScalarExpr::Column(TupleColumn { relation: 1, field: "tier".into() }),
                        ScalarExpr::Literal(text("safe")),
                    ],
                },
                value: ScalarExpr::Literal(Value::Bool(true)),
            }],
            otherwise: Box::new(ScalarExpr::Case {
                branches: vec![CaseBranch {
                    condition: ScalarExpr::Apply {
                        op: ScalarOp::Gt,
                        args: vec![
                            ScalarExpr::CastDecimal {
                                value: Box::new(ScalarExpr::Column(TupleColumn { relation: 1, field: "raw_dec".into() })),
                                target: CheckedDecimalCast { precision: 10, scale: 2 },
                            },
                            ScalarExpr::Literal(Value::Decimal { scale: 2, unscaled: 0 }),
                        ],
                    },
                    value: ScalarExpr::Literal(Value::Bool(true)),
                }],
                otherwise: Box::new(ScalarExpr::Literal(Value::Bool(false))),
            }),
        });
        assert!(nested_case_cast.is_fallible());
        for run in [[0, 1], [1, 0]] {
            assert_eq!(
                fold_with_matching(&orders, &rights_no_item, &run, &[(0, "customer")], nested_case_cast.clone()).unwrap(),
                vec![]
            );
            let err = fold_with_matching(&orders, &rights_with_item, &run, &[(0, "customer")], nested_case_cast.clone())
                .unwrap_err();
            assert_eq!(err.code, SCALAR_INEXACT);
        }

        // 6. Left-join null extension + inner join elimination (P01-4).
        let case_on_null_partner = TuplePredicate::Expr(ScalarExpr::Case {
            branches: vec![CaseBranch {
                condition: ScalarExpr::Apply {
                    op: ScalarOp::IsNull,
                    args: vec![ScalarExpr::Column(TupleColumn { relation: 1, field: "points".into() })],
                },
                value: ScalarExpr::Apply {
                    op: ScalarOp::Gt,
                    args: vec![
                        ScalarExpr::Apply {
                            op: ScalarOp::Add,
                            args: vec![
                                ScalarExpr::Column(TupleColumn { relation: 0, field: "limit".into() }),
                                ScalarExpr::Literal(Value::Int64(1)),
                            ],
                        },
                        ScalarExpr::Literal(Value::Int64(0)),
                    ],
                },
            }],
            otherwise: Box::new(ScalarExpr::Literal(Value::Bool(false))),
        });
        let left_unmatched_no_item = [
            Right { relationship: related(0, Mode::Left, true), left: "customer", rows: vec![] },
            Right { relationship: related(0, Mode::Inner, true), left: "sku", rows: no_items },
        ];
        let left_unmatched_with_item = [
            Right { relationship: related(0, Mode::Left, true), left: "customer", rows: vec![] },
            Right { relationship: related(0, Mode::Inner, true), left: "sku", rows: matching_items },
        ];
        for run in [[0, 1], [1, 0]] {
            assert_eq!(
                fold_with_matching(&orders, &left_unmatched_no_item, &run, &[(0, "customer")], case_on_null_partner.clone())
                    .unwrap(),
                vec![]
            );
            let err = fold_with_matching(
                &orders,
                &left_unmatched_with_item,
                &run,
                &[(0, "customer")],
                case_on_null_partner.clone(),
            )
            .unwrap_err();
            assert_eq!(err.code, SCALAR_OVERFLOW);
            // Null + 1 evaluates to Null (falsy), never overflowing on unmatched left partner.
            assert_eq!(
                fold_with_matching(&orders, &left_unmatched_with_item, &run, &[(0, "customer")], overflow_customer.clone())
                    .unwrap(),
                vec![]
            );
        }
    }
}
