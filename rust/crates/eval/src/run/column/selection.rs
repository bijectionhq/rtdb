use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use rtdb_storage_encoding::demand;
use rtdb_scalar::truth::{self, Definite};

use super::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;
use selection_step::{self as step, Connective};

pub(super) struct ActiveRows<'a> {
    rows: std::borrow::Cow<'a, RowMask>,
    _charge: Option<Arc<MemoryReservation>>,
}

impl std::ops::Deref for ActiveRows<'_> {
    type Target = RowMask;

    fn deref(&self) -> &RowMask {
        &self.rows
    }
}

/// What a candidate is tested for against the operand of a selection.
#[derive(Clone, Copy)]
pub(super) enum Candidate {
    /// The operand equals it.
    Equal,
    /// The operand lies at or above it.
    AtLeast(PredicateOrder),
    /// The operand lies at or below it.
    AtMost(PredicateOrder),
}

impl Candidate {
    fn operator(self) -> BinaryOp {
        match self {
            Self::Equal => BinaryOp::Eq,
            Self::AtLeast(_) => BinaryOp::GtEq,
            Self::AtMost(_) => BinaryOp::LtEq,
        }
    }

    /// Whether the operand `left` passes the test against the candidate `right`.
    fn holds(self, left: &Value, right: &Value, ctx: &EvalContext<'_>) -> Result<Option<bool>> {
        match self {
            Self::Equal if step::unknown_equality(is_null(left), is_null(right)) => Ok(None),
            Self::Equal => membership_comparison(left, right, ctx),
            Self::AtLeast(order) => ordered(order, left, right, Relation::GtEq, ctx),
            Self::AtMost(order) => ordered(order, left, right, Relation::LtEq, ctx),
        }
    }
}

pub(super) fn filtered_mask<'a>(
    mask: &'a RowMask,
    bits: &BooleanBuffer,
    ctx: &EvalContext<'_>,
) -> Result<ActiveRows<'a>> {
    debug_assert_eq!(mask.len(), bits.len());
    let count = bits.count_set_bits();
    if step::whole_page(count, mask.len()) {
        return Ok(ActiveRows {
            rows: std::borrow::Cow::Borrowed(mask),
            _charge: None,
        });
    }
    let charge = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        count,
        size_of::<usize>(),
    )?)?;
    let rows = match mask {
        RowMask::All(_) => RowMask::Indices(places(bits)),
        RowMask::One(_) | RowMask::Indices(_) => mask.at(places(bits)),
    };
    Ok(ActiveRows {
        rows: std::borrow::Cow::Owned(rows),
        _charge: Some(charge),
    })
}

pub(super) struct SelectedPiece {
    positions: Vec<usize>,
    value: BatchValue,
    _charge: Arc<MemoryReservation>,
}

impl SelectedPiece {
    pub(super) fn new(
        bits: &BooleanBuffer,
        value: BatchValue,
        ctx: &EvalContext<'_>,
    ) -> Result<Self> {
        let count = bits.count_set_bits();
        let charge = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
            count,
            size_of::<usize>(),
        )?)?;
        Ok(Self {
            positions: places(bits),
            value,
            _charge: charge,
        })
    }

    /// Gather a value that still covers the original page using the positions kept for the merge.
    pub(super) fn picked(bits: &BooleanBuffer, value: BatchValue, ctx: &EvalContext<'_>) -> Result<Self> {
        let mut piece = Self::new(bits, value, ctx)?;
        if let BatchValue::Array(vector) = &piece.value {
            piece.value = BatchValue::Array(vector.pick(&piece.positions, ctx)?);
        }
        Ok(piece)
    }
}

pub(super) fn merge_vectors(
    len: usize,
    declared: &LogicalType,
    mut pieces: Vec<SelectedPiece>,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    pieces.retain(|piece| !piece.positions.is_empty());
    if pieces.is_empty() {
        return Ok(BatchValue::Scalar(Value::Null));
    }
    let count = pieces.len();
    if let Some(piece) = pieces.pop_if(|piece| step::only_piece(count, piece.positions.len(), len)) {
        return Ok(piece.value);
    }
    interleave_pieces(len, declared, pieces, ctx)
}

fn interleave_pieces(
    len: usize, declared: &LogicalType, pieces: Vec<SelectedPiece>, ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let covered = pieces
        .iter()
        .map(|piece| piece.positions.len())
        .sum::<usize>();
    let gap = step::leaves_gap(covered, len);
    let logical = merged_type(declared, &pieces, gap);
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        len,
        size_of::<(usize, usize)>(),
    )?)?;
    let positions = pieces.iter().map(|piece| piece.positions.as_slice()).collect::<Vec<_>>();
    let picks = crate::pieces::picks(len, &positions, gap).ok_or_else(row_missing)?;
    let columns = gathered(pieces, &logical, gap, ctx)?;
    let arrays = columns
        .iter()
        .map(|vector| vector.column.array().as_ref())
        .collect::<Vec<_>>();
    let bound = kernel::interleave_arrays_bound(&arrays, &picks)?;
    let result = kernel::run_bounded_array(&[], bound, ctx.budget, || {
        rtdb_columnar::copy_selected_cells(&arrays, &picks)
    })?;
    Vector::new(ChargedColumn::from_funded(result, ctx.budget)?, logical).map(BatchValue::Array)
}

/// The type that `declared` and every piece fit in, with a null for the rows of a gap.
fn merged_type(declared: &LogicalType, pieces: &[SelectedPiece], gap: bool) -> LogicalType {
    let logical = pieces.iter().fold(declared.clone(), |ty, piece| {
        ty.join(&match &piece.value {
            BatchValue::Scalar(value) => value.logical_type(),
            BatchValue::Array(vector) => vector.logical.clone(),
        })
    });
    if gap { logical.maybe() } else { logical }
}

/// The columns that the rows of a page are picked from. The one that `picks` calls spare holds the null of a gap.
fn gathered(pieces: Vec<SelectedPiece>, logical: &LogicalType, gap: bool, ctx: &EvalContext<'_>) -> Result<Vec<Vector>> {
    let mut columns = Vec::with_capacity(step::gathered_columns(pieces.len(), gap));
    if gap {
        columns.push(BatchValue::Scalar(Value::Null).materialize(logical, 1, ctx)?);
    }
    for piece in pieces {
        columns.push(piece.value.materialize(logical, piece.positions.len(), ctx)?);
    }
    Ok(columns)
}

impl ProgramRun<'_> {
    #[allow(clippy::too_many_arguments)]
    fn case_by_volatility(
        &mut self, volatile: bool, branches: &[(ProgramNode, ProgramNode)], otherwise: &ProgramNode,
        ty: &LogicalType, batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if volatile {
            self.volatile_case(branches, otherwise, ty, batch, mask, ctx)
        } else {
            self.searched_case(branches, otherwise, ty, batch, mask, ctx)
        }
    }

    pub(super) fn eval_vector_selection(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let _scratch = bitmap_scratch(mask.len(), ctx)?;
        match node {
            SelectionNode::Case { volatility, branches, otherwise, data_type } => {
                self.case_by_volatility(volatility.is_volatile(), branches, otherwise, data_type, batch, mask, ctx)
            }
            SelectionNode::SimpleCase { operand, branches, otherwise, data_type } => {
                let operand = self.eval_vector(operand, batch, mask, ctx)?;
                self.eval_vector_case(Some(&operand), branches, otherwise, data_type, batch, mask, ctx)
            }
            SelectionNode::Coalesce { items, data_type } => self.coalesce(items, data_type, batch, mask, ctx),
            SelectionNode::And { .. } | SelectionNode::Or { .. } | SelectionNode::In { .. } | SelectionNode::Between { .. } => {
                boolean_result(self.truth_form(node, batch, mask, ctx)?, ctx)
            }
        }
    }

    /// The truths of a form that gives a truth value: an AND, an OR, an IN or a BETWEEN.
    fn truth_form(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        match node {
            SelectionNode::And { left, right, .. } => self.connective(Connective::And, left, right, batch, mask, ctx),
            SelectionNode::Or { left, right, .. } => self.connective(Connective::Or, left, right, batch, mask, ctx),
            _ => self.compared_form(node, batch, mask, ctx),
        }
    }

    /// A CASE of which some part gives another value each time it is read: each row reads its own branch once.
    fn volatile_case(
        &mut self,
        branches: &[(ProgramNode, ProgramNode)],
        otherwise: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut rows = mask.iter();
        evaluate_rows(ty, mask.len(), ctx, move |_| {
            let row = RowMask::One(rows.next().ok_or_else(row_missing)?);
            for (test, value) in branches {
                let test = self.eval_vector(test, batch, &row, ctx)?;
                if truth::tested(truth_of(&test.read(0)?), Definite::IsTrue) {
                    return self.eval_vector(value, batch, &row, ctx)?.read(0);
                }
            }
            self.eval_vector(otherwise, batch, &row, ctx)?.read(0)
        })
    }

    fn searched_case(
        &mut self,
        branches: &[(ProgramNode, ProgramNode)],
        otherwise: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        match self.eval_vector_case(None, branches, otherwise, ty, batch, mask, ctx) {
            Err(error) if step::replays(mask.len(), is_of_a_row(&error)) => {
                // A branch-wide pass can reach a later row first. Replay nonvolatile branches
                // in input order to report the first reached value error.
                for row in mask.iter() {
                    self.eval_vector_case(None, branches, otherwise, ty, batch, &RowMask::One(row), ctx)?;
                }
                Err(error)
            }
            result => result,
        }
    }

    fn coalesce(
        &mut self,
        items: &[ProgramNode],
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut remaining = BooleanBuffer::new_set(mask.len());
        let mut pieces = Vec::new();
        for item in items {
            if step::none_ask(remaining.count_set_bits()) {
                break;
            }
            let active = filtered_mask(mask, &remaining, ctx)?;
            let value = self.eval_vector(item, batch, &active, ctx)?;
            let present = value.present(active.len());
            let count = present.count_set_bits();
            if step::none_ask(count) {
                continue;
            }
            if step::whole_page(count, mask.len()) {
                return Ok(value);
            }
            if step::whole_page(count, active.len()) {
                pieces.push(SelectedPiece::new(&remaining, value, ctx)?);
                break;
            }
            let taken = lift_bits(&remaining, &present)?;
            remaining = &remaining & &!&taken;
            pieces.push(if step::whole_page(active.len(), mask.len()) {
                SelectedPiece::picked(&taken, value, ctx)?
            } else {
                SelectedPiece::new(&taken, value.pick(&places(&present), ctx)?, ctx)?
            });
        }
        merge_vectors(mask.len(), ty, pieces, ctx)
    }

    /// The truths of an IN or a BETWEEN.
    fn compared_form(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        if step::many_rows(mask.len()) {
            match self.short_form(node, batch, mask, ctx) {
                Err(error) if is_of_a_row(&error) => ctx.check_cancelled()?,
                truths => return truths,
            }
        }
        self.comparison_rows(node, batch, mask, ctx)
    }

    fn comparison_rows(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        // The row path answers each row, and evaluates each operand once for it, however deep the forms are nested. So a
        // comparison that fails for a row is let go where another one decides.
        let mut truths = arrow_array::builder::BooleanBuilder::with_capacity(mask.len());
        for row in mask.iter() {
            ctx.check_cancelled()?;
            let truth = self.eval_selection(node, EvalInput::Batch(batch), &RowMask::One(row), ctx)?;
            truths.append_option(truth_of(&truth));
        }
        Ok(truths.finish())
    }

    /// An IN or a BETWEEN over a page in which no comparison fails: the connective of its comparisons, row by row, where a
    /// comparison is read only for the rows that the ones before it do not decide.
    fn short_form(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let len = mask.len();
        match node {
            SelectionNode::In { input, values, negated, .. } => {
                let lhs = self.eval_vector(input, batch, mask, ctx)?;
                self.membership(&lhs, values, *negated, batch, mask, ctx)
            }
            SelectionNode::Between { operand, low, high, symmetric, order, .. } => {
                let operand = self.eval_vector(operand, batch, mask, ctx)?;
                let every = BooleanBuffer::new_set(len);
                let forward = self.compare_bounds(*order, &operand, low, high, batch, mask, &every, ctx)?;
                if !*symmetric {
                    return Ok(forward);
                }
                let reverse = !&tested_bits(&forward, Definite::IsTrue);
                let backward = self.compare_bounds(*order, &operand, high, low, batch, mask, &reverse, ctx)?;
                Ok(kleene(&forward, &backward, false))
            }
            _ => Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "Only IN and BETWEEN have a written-out form")),
        }
    }

    fn membership(
        &mut self, lhs: &BatchValue, values: &[ProgramNode], negated: bool,
        batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        if let Some(truths) = literal_membership(lhs, values, negated, mask.len(), ctx)? {
            return Ok(truths);
        }
        let mut state = BooleanArray::new(BooleanBuffer::new_unset(mask.len()), None);
        for candidate in values {
            let matched = tested_bits(&state, Definite::IsTrue);
            let demand = !&matched;
            if step::none_ask(demand.count_set_bits()) {
                break;
            }
            let compared = self.compare_candidate(Candidate::Equal, lhs, candidate, batch, mask, &demand, ctx)?;
            state = kleene(&state, &expand_boolean(&demand, &compared)?, false);
        }
        Ok(if negated { negation(&state) } else { state })
    }

    /// The rows of `mask` that a predicate is true for, as a WHERE and an ON ask it: a conjunct that is false or unknown keeps
    /// the failure of another one from the row (Lean `Query.Failures.every`).
    pub(in crate::run) fn passing(
        &mut self,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        match conjuncts(node) {
            Some((left, right)) => self.connective(Connective::Every, left, right, batch, mask, ctx),
            None => self.operand(None, node, batch, mask, ctx),
        }
    }

    /// The truths of one operand of `connective`, or of a whole predicate. Of a predicate only true counts.
    fn operand(
        &mut self,
        connective: Option<Connective>,
        node: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let message = match connective {
            Some(Connective::And) => "AND requires boolean operands",
            Some(Connective::Or) => "OR requires boolean operands",
            Some(Connective::Every) if conjuncts(node).is_some() => return crate::nested(|| self.passing(node, batch, mask, ctx)),
            Some(Connective::Every) | None => "Predicate must evaluate to a boolean",
        };
        let truths = self.eval_vector(node, batch, mask, ctx)?.boolean(mask.len(), ctx, message)?;
        Ok(Self::operand_truths(connective, truths))
    }

    fn operand_truths(connective: Option<Connective>, truths: BooleanArray) -> BooleanArray {
        if step::keeps_unknown(connective) { truths } else { BooleanArray::new(tested_bits(&truths, Definite::IsTrue), None) }
    }

    /// Two operands joined. An operand that fails for a row fails the row only where the other one does not decide alone, so
    /// the order in which the operands are written decides nothing (Lean `Query.Failures.both`, `Query.Failures.every`).
    fn connective(
        &mut self,
        connective: Connective,
        left: &ProgramNode,
        right: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let first = match self.operand(Some(connective), left, batch, mask, ctx) {
            Err(error) if is_of_a_row(&error) => return self.beside_failure(error, connective, left, right, batch, mask, ctx),
            result => result?,
        };
        self.connect_right(connective, first, right, batch, mask, ctx)
    }

    fn connect_right(
        &mut self, connective: Connective, first: BooleanArray, right: &ProgramNode,
        batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let and = step::needs_both(connective);
        // The truth that decides alone (`truth::absorbs`): false for AND, true for OR.
        let absorbing = if and { Definite::IsFalse } else { Definite::IsTrue };
        // The right operand is read where the left one does not absorb.
        let demand = !&tested_bits(&first, absorbing);
        let active = filtered_mask(mask, &demand, ctx)?;
        if active.is_empty() {
            return Ok(first);
        }
        let second = self.operand(Some(connective), right, batch, &active, ctx)?;
        let second = if step::whole_page(active.len(), mask.len()) { second } else { expand_boolean(&demand, &second)? };
        Ok(kleene(&first, &second, and))
    }

    /// Two operands joined where the left one failed with `error` for some row of `mask`.
    #[allow(clippy::too_many_arguments)]
    fn beside_failure(
        &mut self,
        error: Anomaly,
        connective: Connective,
        left: &ProgramNode,
        right: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        ctx.check_cancelled()?;
        if !step::many_rows(mask.len()) {
            let result = self.operand(Some(connective), right, batch, mask, ctx);
            return Self::resolve_failure(error, connective, result);
        }
        // Only the rows for which the left operand fails read the right one in its place. Row by row, each operand
        // is evaluated once more for a row, however deep the connectives are nested, and a volatile one gives the
        // value that the page drew (`draws.rs`).
        let mut truths = arrow_array::builder::BooleanBuilder::with_capacity(mask.len());
        for row in mask.iter() {
            ctx.check_cancelled()?;
            let truth = self.connective(connective, left, right, batch, &RowMask::One(row), ctx)?;
            truths.append_option(truth.iter().next().ok_or_else(row_missing)?);
        }
        Ok(truths.finish())
    }

    fn resolve_failure(error: Anomaly, connective: Connective, result: Result<BooleanArray>) -> Result<BooleanArray> {
        match result {
            Ok(right) if truth::connected(step::needs_both(connective), None, right.iter().next()).is_some() => Ok(right),
            Err(other) if !is_of_a_row(&other) => Err(other),
            _ => Err(error),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_vector_case(
        &mut self,
        operand: Option<&BatchValue>,
        branches: &[(ProgramNode, ProgramNode)],
        otherwise: &ProgramNode,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let len = mask.len();
        let mut remaining = operand.map_or_else(
            || BooleanBuffer::new_set(len),
            |operand| operand.present(len),
        );
        let mut otherwise_rows = !&remaining;
        let mut pieces = Vec::new();
        for (test, value) in branches {
            if step::none_ask(remaining.count_set_bits()) {
                break;
            }
            let decisions = self.branch_truths(operand, test, batch, mask, &remaining, ctx)?;
            let taken = lift_bits(&remaining, &tested_bits(&decisions, Definite::IsTrue))?;
            if step::whole_page(taken.count_set_bits(), len) {
                return self.eval_vector(value, batch, mask, ctx);
            }
            remaining = &remaining & &!&taken;
            self.take_branch(&mut pieces, &taken, value, batch, mask, ctx)?;
        }
        if pieces.is_empty() && !mask.is_empty() {
            return self.eval_vector(otherwise, batch, mask, ctx);
        }
        otherwise_rows = &otherwise_rows | &remaining;
        self.take_branch(&mut pieces, &otherwise_rows, otherwise, batch, mask, ctx)?;
        merge_vectors(len, ty, pieces, ctx)
    }

    fn take_branch(
        &mut self, pieces: &mut Vec<SelectedPiece>, taken: &BooleanBuffer, value: &ProgramNode,
        batch: &ColumnBatch, mask: &RowMask, ctx: &EvalContext<'_>,
    ) -> Result<()> {
        if !step::none_ask(taken.count_set_bits()) {
            let rows = filtered_mask(mask, taken, ctx)?;
            let value = self.eval_vector(value, batch, &rows, ctx)?;
            pieces.push(SelectedPiece::new(taken, value, ctx)?);
        }
        Ok(())
    }

    /// Whether the rows of `asking` take a branch: its test equals the operand of the CASE, or is true where there is none.
    fn branch_truths(
        &mut self,
        operand: Option<&BatchValue>,
        test: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        asking: &BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        if let Some(operand) = operand {
            return self.compare_candidate(Candidate::Equal, operand, test, batch, mask, asking, ctx);
        }
        let active = filtered_mask(mask, asking, ctx)?;
        let test = self.eval_vector(test, batch, &active, ctx)?;
        case_truth(&test, active.len(), ctx)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn compare_candidate(
        &mut self,
        test: Candidate,
        lhs: &BatchValue,
        rhs: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        demand: &BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let active = filtered_mask(mask, demand, ctx)?;
        if active.is_empty() {
            return Ok(BooleanArray::new_null(0));
        }
        let rhs = self.eval_vector(rhs, batch, &active, ctx)?;
        let picked;
        let left = if matches!(lhs, BatchValue::Scalar(_)) || step::whole_page(active.len(), mask.len()) {
            lhs
        } else {
            // Only a whole input page numbers its operand positions like the batch.
            picked = match (mask, &*active) {
                (RowMask::All(_), RowMask::Indices(rows)) => lhs.pick(rows, ctx)?,
                _ => lhs.pick(&places(demand), ctx)?,
            };
            &picked
        };
        if let Some(result) = compare_arrow(test.operator(), left, &rhs, active.len(), ctx)? {
            return result.boolean(
                active.len(),
                ctx,
                "Comparison must return a boolean",
            );
        }
        compare_rows(test, left, &rhs, active.len(), ctx)
    }

    #[allow(clippy::too_many_arguments)]
    fn compare_bounds(
        &mut self,
        order: PredicateOrder,
        lhs: &BatchValue,
        low: &ProgramNode,
        high: &ProgramNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        demand: &BooleanBuffer,
        ctx: &EvalContext<'_>,
    ) -> Result<BooleanArray> {
        let lower = self.compare_candidate(Candidate::AtLeast(order), lhs, low, batch, mask, demand, ctx)?;
        // False alone decides an AND (`truth::absorbs`).
        let upper_rows = lift_bits(demand, &!&tested_bits(&lower, Definite::IsFalse))?;
        let upper =
            self.compare_candidate(Candidate::AtMost(order), lhs, high, batch, mask, &upper_rows, ctx)?;
        Ok(kleene(
            &expand_boolean(demand, &lower)?,
            &expand_boolean(&upper_rows, &upper)?,
            true,
        ))
    }
}

/// Plain literal lists have no per-row effects or conversions. Keep the evaluated subject even
/// when the index cannot be admitted, so the ordered comparisons never draw the subject again.
fn literal_membership<'a>(
    lhs: &'a BatchValue, values: &'a [ProgramNode], negated: bool, len: usize, ctx: &EvalContext<'_>,
) -> Result<Option<BooleanArray>> {
    let BatchValue::Array(vector) = lhs else { return Ok(None); };
    let array = vector.column.array();
    if !step::admits_literal_index(array.len(), values.len(), len) {
        return Ok(None);
    }
    match lhs.monomorphic_scalar() {
        Some(ScalarType::I64) => {
            let Some(ints) = array.as_any().downcast_ref::<arrow_array::Int64Array>() else { return Ok(None); };
            scan_literals(values, ints.iter(), |value| match value {
                Value::I64(n) => Some(*n), _ => None,
            }, negated, ctx)
        }
        Some(ScalarType::Utf8) => {
            let Some(texts) = array.as_any().downcast_ref::<arrow_array::StringArray>() else { return Ok(None); };
            scan_literals(values, texts.iter(), |value| match value {
                Value::Utf8(s) => Some(s.as_str()), _ => None,
            }, negated, ctx)
        }
        _ => Ok(None),
    }
}

fn scan_literals<'a, T: Ord>(
    values: &'a [ProgramNode], cells: impl ExactSizeIterator<Item = Option<T>>,
    key: impl Fn(&'a Value) -> Option<T>, negated: bool, ctx: &EvalContext<'_>,
) -> Result<Option<BooleanArray>> {
    let Some(bytes) = values.len().checked_mul(size_of::<T>()) else { return Ok(None); };
    let Some(_keys) = ctx.budget.try_reserve(bytes) else { return Ok(None); };
    let mut keys = Vec::with_capacity(values.len());
    let mut absent = false;
    for (index, node) in values.iter().enumerate() {
        let ProgramNode::Lowered(LoweredNode::Literal { value, .. }) = node else { return Ok(None); };
        if step::looks_up(index) { ctx.check_cancelled()?; }
        if is_null(value) {
            absent = true;
        } else if let Some(key) = key(value) {
            keys.push(key);
        } else {
            return Ok(None);
        }
    }
    let rows = if step::linear_lookup(keys.len()) {
        member_words(cells, |cell| keys.contains(cell), absent, negated, ctx)?
    } else {
        keys.sort_unstable();
        member_words(cells, |cell| keys.binary_search(cell).is_ok(), absent, negated, ctx)?
    };
    Ok(Some(rows))
}

/// One pass over the active cells. Null members turn misses into unknowns, even for NOT IN.
fn member_words<T>(
    mut cells: impl ExactSizeIterator<Item = Option<T>>, contains: impl Fn(&T) -> bool,
    absent: bool, negated: bool, ctx: &EvalContext<'_>,
) -> Result<BooleanArray> {
    let len = cells.len();
    let mut values = Vec::with_capacity(len.div_ceil(64));
    let mut validity = Vec::with_capacity(len.div_ceil(64));
    for start in (0..len).step_by(64) {
        if step::looks_up(start) { ctx.check_cancelled()?; }
        let (mut matched, mut present) = (0u64, 0u64);
        for (bit, cell) in cells.by_ref().take(64).enumerate() {
            if let Some(cell) = cell {
                (matched, present) = step::record_member(matched, present, bit, contains(&cell));
            }
        }
        let (value, known) = truth::within_words(matched, present, absent);
        values.push(if negated { truth::not_words(value, known) } else { value });
        validity.push(known);
    }
    Ok(truth_column(len, values, validity))
}

/// The first `len` rows of two operands compared one by one, where no Arrow kernel compares them.
fn compare_rows(test: Candidate, left: &BatchValue, right: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<BooleanArray> {
    let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(len);
    for row in 0..len {
        if step::looks_up(row) {
            ctx.check_cancelled()?;
        }
        builder.append_option(test.holds(left.read_ref(row)?.as_ref(), right.read_ref(row)?.as_ref(), ctx)?);
    }
    Ok(builder.finish())
}

fn case_truth(value: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<BooleanArray> {
    if matches!(value.physical_type()?, DataType::Boolean | DataType::Null) {
        return value.boolean(len, ctx, "CASE requires a boolean condition");
    }
    case_value_truths(value, len, ctx)
}

fn case_value_truths(value: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<BooleanArray> {
    let mut builder = BooleanBufferBuilder::new(len);
    for row in 0..len {
        if step::looks_up(row) {
            ctx.check_cancelled()?;
        }
        builder.append(truth::tested(truth_of(value.read_ref(row)?.as_ref()), Definite::IsTrue));
    }
    Ok(BooleanArray::new(builder.finish(), None))
}

/// The complete words and, only for a partial last word, its zero-padded bits.
fn packed_words(bits: &BooleanBuffer) -> impl Iterator<Item = u64> + '_ {
    let chunks = bits.bit_chunks();
    chunks.iter().chain(step::has_partial_word(chunks.remainder_len()).then(|| chunks.remainder_bits()))
}

/// A boolean column's rows as word truths `(value, known)`, 64 rows a word: a NULL row is unknown.
fn truth_words(array: &BooleanArray) -> impl Iterator<Item = (u64, u64)> + '_ {
    let known = array.nulls().into_iter()
        .flat_map(|nulls| packed_words(nulls.inner()))
        .chain(std::iter::repeat(u64::MAX));
    packed_words(array.values()).zip(known)
}

/// The boolean column of `len` rows of word truths.
fn truth_column(len: usize, value: Vec<u64>, known: Vec<u64>) -> BooleanArray {
    let nulls = NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(known), 0, len));
    BooleanArray::new(BooleanBuffer::new(Buffer::from_vec(value), 0, len), Some(nulls).filter(|nulls| step::has_unknown(nulls.null_count())))
}

/// The rows of a boolean column that pass `test`, decided per word by verified `truth::test_words`.
pub(super) fn tested_bits(array: &BooleanArray, test: Definite) -> BooleanBuffer {
    let words: Vec<u64> = truth_words(array).map(|(value, known)| truth::test_words(value, known, test)).collect();
    BooleanBuffer::new(Buffer::from_vec(words), 0, array.len())
}

/// `NOT` of a boolean column through verified `truth::not_words`: an unknown row stays unknown.
pub(super) fn negation(array: &BooleanArray) -> BooleanArray {
    let (value, known) = truth_words(array).map(|(value, known)| (truth::not_words(value, known), known)).unzip();
    truth_column(array.len(), value, known)
}

/// The rows of a page as packed words, for `demand`.
fn words(bits: &BooleanBuffer) -> Vec<u64> { packed_words(bits).collect() }

/// The set rows in order: the order in which an operand is evaluated for them.
fn places(bits: &BooleanBuffer) -> Vec<usize> { demand::places(&words(bits), bits.len(), bits.count_set_bits()) }

/// The rows of `active` whose own decision is set. `decided` has one decision for each of them, in order.
pub(super) fn lift_bits(active: &BooleanBuffer, decided: &BooleanBuffer) -> Result<BooleanBuffer> {
    if active.len() == decided.len() && step::whole_page(active.count_set_bits(), active.len()) {
        return Ok(decided.clone());
    }
    let rows = demand::lift(&words(active), active.len(), &words(decided), decided.len()).ok_or_else(row_missing)?;
    Ok(BooleanBuffer::new(Buffer::from_vec(rows), 0, active.len()))
}

/// The truth of each row of `active`, which `values` holds in order, and unknown for every other row.
fn expand_boolean(active: &BooleanBuffer, values: &BooleanArray) -> Result<BooleanArray> {
    if active.len() == values.len() && step::whole_page(active.count_set_bits(), active.len()) {
        return Ok(values.clone());
    }
    let (value, known): (Vec<_>, Vec<_>) = truth_words(values).unzip();
    let value = step::true_words(&value, &known);
    let active_rows = words(active);
    let lifted = |decided: &[u64]| demand::lift(&active_rows, active.len(), decided, values.len()).ok_or_else(row_missing);
    Ok(truth_column(active.len(), lifted(&value)?, lifted(&known)?))
}

/// `AND` (`and`) or `OR` of two boolean columns of one length, row by row through verified `truth::and_words` or
/// `truth::or_words`.
fn kleene(left: &BooleanArray, right: &BooleanArray, and: bool) -> BooleanArray {
    debug_assert_eq!(left.len(), right.len());
    let connective: fn(u64, u64, u64, u64) -> (u64, u64) = if and { truth::and_words } else { truth::or_words };
    let (value, known) = truth_words(left).zip(truth_words(right))
        .map(|((lv, lk), (rv, rk))| connective(lv, lk, rv, rk))
        .unzip();
    truth_column(left.len(), value, known)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_demand_shares_sliced_storage_and_sparse_demand_checks_cardinality() {
        let values = BooleanArray::from(vec![Some(false), None, Some(true), Some(false)]).slice(1, 3);
        let full = BooleanBuffer::new_set(3);
        let lifted = lift_bits(&full, values.values()).unwrap();
        let expanded = expand_boolean(&full, &values).unwrap();
        assert_eq!(lifted.values().as_ptr(), values.values().values().as_ptr());
        assert_eq!(lifted.offset(), values.values().offset());
        assert_eq!(expanded.values().values().as_ptr(), values.values().values().as_ptr());
        assert_eq!(expanded.iter().collect::<Vec<_>>(), [None, Some(true), Some(false)]);
        let sparse = [false, true, true].into_iter().collect::<BooleanBuffer>();
        let short = values.slice(1, 1);
        assert!(lift_bits(&sparse, short.values()).is_err());
        assert!(expand_boolean(&sparse, &short).is_err());
        let sparse = expand_boolean(&sparse, &values.slice(1, 2)).unwrap();
        assert_eq!(sparse.iter().collect::<Vec<_>>(), [None, Some(true), Some(false)]);
    }

    #[test]
    fn a_broadcast_operand_borrows_one_payload_at_every_position() {
        let scalar = BatchValue::Scalar(Value::Utf8("borrowed".into()));
        let left = scalar.read_ref(0).unwrap();
        let right = scalar.read_ref(1024).unwrap();
        assert!(std::ptr::eq(left.as_ref(), right.as_ref()));
    }

    #[test]
    fn sliced_truth_words_match_scalar_logic_with_hidden_true_bits() {
        let bits = |period: usize| (0..160).map(|row| row % period != 0).collect::<BooleanBuffer>();
        let nullable = BooleanArray::new(bits(2), Some(NullBuffer::new(bits(3))));
        let all_known = BooleanArray::new(bits(5), None);
        for len in [0, 1, 63, 64, 65, 127, 128, 129] {
            let left = nullable.slice(7, len);
            let right = all_known.slice(13, len);
            assert_eq!(truth_words(&left).count(), len.div_ceil(64));
            for test in [Definite::IsTrue, Definite::IsFalse, Definite::IsKnown, Definite::IsUnknown] {
                let expected = left.iter().map(|value| truth::tested(value, test));
                assert!(tested_bits(&left, test).iter().eq(expected));
            }
            assert!(negation(&left).iter().eq(left.iter().map(truth::not)));
            let pairs = || left.iter().zip(right.iter());
            assert!(kleene(&left, &right, true).iter().eq(pairs().map(|(a, b)| truth::and(a, b))));
            assert!(kleene(&left, &right, false).iter().eq(pairs().map(|(a, b)| truth::or(a, b))));
        }
    }
}
