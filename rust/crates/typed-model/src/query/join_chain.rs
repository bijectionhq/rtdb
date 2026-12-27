#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod window_step;

use run_order::Step;
use window_step::{all_earlier, barriers_fit, count_fits, emits_rows, widens};

use super::equijoin::{left_alone, shows_right, Mode};
use crate::errors::INVALID_PREDICATE;
use rtdb_value::error::{Anomaly, Result};

/// The most relationships one request composes.
pub const MAX_RELATIONSHIPS: usize = 7;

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

pub const fn widening(mode: Mode, unique: bool) -> u8 {
    widens(shows_right(mode), left_alone(mode, false), unique)
}

pub fn invalid(detail: &'static str) -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, detail) }

/// Generalized topological execution order for relationships whose composite or computed left keys
/// may reference multiple earlier relations. Every parent must emit its rows (base, inner, or left).
pub fn order_dag(relationships: &[DagRelationship]) -> Result<Vec<usize>> {
    order_dag_with_barriers(relationships, &[])
}

/// Topological execution order honoring both parent dependencies and explicit extra precedence
/// barriers (`barriers[at]` lists 0-based earlier steps `< at` that must execute before `at`,
/// e.g. for noncommuting joins or fallible scalar-expression effect barriers).
pub fn order_dag_with_barriers(relationships: &[DagRelationship], barriers: &[Vec<usize>]) -> Result<Vec<usize>> {
    if !count_fits(relationships.len(), MAX_RELATIONSHIPS) {
        return Err(invalid("A join names 1 to 7 relationships"));
    }
    if !barriers_fit(barriers.len(), relationships.len()) {
        return Err(invalid("Join ordering barriers must match relationship count"));
    }
    let shown: Vec<bool> = relationships.iter().map(|relationship| shows_right(relationship.mode)).collect();
    for (at, relationship) in relationships.iter().enumerate() {
        require_earlier(&shown, at, relationship, barriers.get(at).map_or(&[][..], Vec::as_slice))?;
    }
    run_all(&steps_of(relationships, barriers))
}

/// Refuses a relationship that reads a later relation or one without rows, or that waits for a later relationship.
fn require_earlier(shown: &[bool], at: usize, relationship: &DagRelationship, required: &[usize]) -> Result<()> {
    if !relationship.parents.iter().all(|&from| emits_rows(shown, at, from)) {
        return Err(invalid("A relationship joins from an earlier relation that emits its rows"));
    }
    if !all_earlier(required, at) {
        return Err(invalid("A join ordering barrier must reference an earlier relationship"));
    }
    Ok(())
}

fn steps_of(relationships: &[DagRelationship], barriers: &[Vec<usize>]) -> Vec<Step> {
    relationships.iter().enumerate()
        .map(|(at, relationship)| Step {
            widens: widening(relationship.mode, relationship.unique),
            needs: relationship.parents.iter().filter_map(|from| from.checked_sub(1))
                .chain(barriers.get(at).into_iter().flatten().copied()).collect(),
        })
        .collect()
}

fn run_all(steps: &[Step]) -> Result<Vec<usize>> {
    let mut order: Vec<usize> = Vec::with_capacity(steps.len());
    while order.len() < steps.len() {
        order.push(run_order::next(steps, &order)
            .ok_or_else(|| invalid("A relationship joins from an earlier relation that emits its rows"))?);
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
