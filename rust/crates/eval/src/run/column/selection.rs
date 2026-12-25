use std::cmp::Ordering;

use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use rtdb_value::truth::{self, Definite};

use super::*;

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

/// How two operands are joined: AND and OR give a truth value, and `Every` says whether both are true, where false and unknown
/// are one answer.
#[derive(Clone, Copy)]
enum Connective { And, Or, Every }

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
}

pub(super) fn filtered_mask<'a>(
    mask: &'a RowMask,
    bits: &BooleanBuffer,
    ctx: &EvalContext<'_>,
) -> Result<ActiveRows<'a>> {
    debug_assert_eq!(mask.len(), bits.len());
    let count = bits.count_set_bits();
    if count == mask.len() {
        return Ok(ActiveRows {
            rows: std::borrow::Cow::Borrowed(mask),
            _charge: None,
        });
    }
    let charge = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        count,
        size_of::<usize>(),
    )?)?;
    let mut rows = Vec::with_capacity(count);
    rows.extend(
        mask.iter()
            .zip(bits.iter())
            .filter_map(|(row, keep)| keep.then_some(row)),
    );
    Ok(ActiveRows {
        rows: std::borrow::Cow::Owned(RowMask::Indices(rows)),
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
        let mut positions = Vec::with_capacity(count);
        positions.extend(bits.set_indices());
        Ok(Self {
            positions,
            value,
            _charge: charge,
        })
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
    if pieces.len() == 1
        && let Some(piece) = pieces.pop_if(|piece| piece.positions.len() == len)
    {
        return Ok(piece.value);
    }
    let covered = pieces
        .iter()
        .map(|piece| piece.positions.len())
        .sum::<usize>();
    let logical = pieces.iter().fold(declared.clone(), |ty, piece| {
        ty.join(&match &piece.value {
            BatchValue::Scalar(value) => value.logical_type(),
            BatchValue::Array(vector) => vector.logical.clone(),
        })
    });
    let logical = if covered < len {
        logical.maybe()
    } else {
        logical
    };
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
        len,
        size_of::<(usize, usize)>(),
    )?)?;
    let mut picks = vec![(0, 0); len];
    let mut columns = Vec::with_capacity(pieces.len() + usize::from(covered < len));
    if covered < len {
        columns.push(BatchValue::Scalar(Value::Null).materialize(&logical, 1, ctx)?);
    }
    for piece in pieces {
        let source = columns.len();
        for (offset, row) in piece.positions.iter().copied().enumerate() {
            *picks.get_mut(row).ok_or_else(row_missing)? = (source, offset);
        }
        columns.push(
            piece
                .value
                .materialize(&logical, piece.positions.len(), ctx)?,
        );
    }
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

impl ProgramRun<'_> {
    pub(super) fn eval_vector_selection(
        &mut self,
        node: &SelectionNode,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let _scratch = bitmap_scratch(mask.len(), ctx)?;
        let len = mask.len();
        match node {
            SelectionNode::Case {
                volatility,
                branches,
                otherwise,
                data_type,
            } => {
                if volatility.is_volatile() {
                    return evaluate_rows(data_type, len, ctx, {
                        let mut rows = mask.iter();
                        move |_| {
                            let row = RowMask::One(rows.next().ok_or_else(row_missing)?);
                            for (test, value) in branches {
                                let test = self.eval_vector(test, batch, &row, ctx)?;
                                if truth::tested(truth_of(&test.read(0)?), Definite::IsTrue) {
                                    return self.eval_vector(value, batch, &row, ctx)?.read(0);
                                }
                            }
                            self.eval_vector(otherwise, batch, &row, ctx)?.read(0)
                        }
                    });
                }
                match self.eval_vector_case(None, branches, otherwise, data_type, batch, mask, ctx) {
                    Err(error) if len > 1 && is_of_a_row(&error) => {
                        // A branch-wide pass can reach a later row first. Replay nonvolatile branches
                        // in input order to report the first reached value error.
                        for row in mask.iter() {
                            self.eval_vector_case(None, branches, otherwise, data_type, batch, &RowMask::One(row), ctx)?;
                        }
                        Err(error)
                    }
                    result => result,
                }
            }
            SelectionNode::SimpleCase {
                operand,
                branches,
                otherwise,
                data_type,
            } => {
                let operand = self.eval_vector(operand, batch, mask, ctx)?;
                self.eval_vector_case(
                    Some(&operand),
                    branches,
                    otherwise,
                    data_type,
                    batch,
                    mask,
                    ctx,
                )
            }
            SelectionNode::Coalesce { items, data_type } => {
                let mut remaining = BooleanBuffer::new_set(len);
                let mut pieces = Vec::with_capacity(items.len());
                for item in items {
                    if remaining.count_set_bits() == 0 {
                        break;
                    }
                    let active = filtered_mask(mask, &remaining, ctx)?;
                    let value = self.eval_vector(item, batch, &active, ctx)?;
                    let present = value.present(active.len());
                    let taken = lift_bits(&remaining, present.iter())?;
                    remaining = &remaining & &!&taken;
                    if taken.count_set_bits() != 0 {
                        let positions = present.set_indices().collect::<Vec<_>>();
                        pieces.push(SelectedPiece::new(
                            &taken,
                            value.pick(&positions, ctx)?,
                            ctx,
                        )?);
                    }
                }
                merge_vectors(len, data_type, pieces, ctx)
            }
            SelectionNode::And { left, right, .. } | SelectionNode::Or { left, right, .. } => {
                let connective = if matches!(node, SelectionNode::And { .. }) { Connective::And } else { Connective::Or };
                boolean_result(self.connective(connective, left, right, batch, mask, ctx)?, ctx)
            }
            SelectionNode::In { volatility, .. } | SelectionNode::Between { volatility, .. } => {
                // A page that fails is asked again, which would draw a volatile operand twice.
                if len > 1 && !volatility.is_volatile() {
                    match self.short_form(node, batch, mask, ctx) {
                        Err(error) if is_of_a_row(&error) => ctx.check_cancelled()?,
                        truths => return boolean_result(truths?, ctx),
                    }
                }
                // The row path answers each row, and evaluates each operand once for it, however deep the forms are nested. So a
                // comparison that fails for a row is let go where another one decides.
                let mut truths = arrow_array::builder::BooleanBuilder::with_capacity(len);
                for row in mask.iter() {
                    ctx.check_cancelled()?;
                    let mut truth = self.eval_selection(node, EvalInput::Batch(batch), &RowMask::One(row), ctx)?;
                    truths.append_option(truth_of(&truth.pop().ok_or_else(row_missing)?));
                }
                boolean_result(truths.finish(), ctx)
            }
        }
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
                let mut state = BooleanArray::new(BooleanBuffer::new_unset(len), None);
                for candidate in values {
                    let matched = tested_bits(&state, Definite::IsTrue);
                    let demand = !&matched;
                    if demand.count_set_bits() == 0 {
                        break;
                    }
                    let compared = self.compare_candidate(Candidate::Equal, &lhs, candidate, batch, mask, &demand, ctx)?;
                    state = kleene(&state, &expand_boolean(&demand, &compared)?, false);
                }
                Ok(if *negated { negation(&state) } else { state })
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
        Ok(match connective {
            Some(Connective::And | Connective::Or) => truths,
            Some(Connective::Every) | None => BooleanArray::new(tested_bits(&truths, Definite::IsTrue), None),
        })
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
        let len = mask.len();
        let and = !matches!(connective, Connective::Or);
        // The truth that decides alone (`truth::absorbs`): false for AND, true for OR.
        let absorbing = if and { Definite::IsFalse } else { Definite::IsTrue };
        let first = match self.operand(Some(connective), left, batch, mask, ctx) {
            Err(error) if is_of_a_row(&error) => {
                ctx.check_cancelled()?;
                if len == 1 {
                    return match self.operand(Some(connective), right, batch, mask, ctx) {
                        Ok(right) if truth::connected(and, None, right.iter().next()).is_some() => Ok(right),
                        Err(other) if !is_of_a_row(&other) => Err(other),
                        _ => Err(error),
                    };
                }
                // Only the rows for which the left operand fails read the right one in its place. Row by row, each operand
                // is evaluated once for a row, however deep the connectives are nested.
                let mut truths = arrow_array::builder::BooleanBuilder::with_capacity(len);
                for row in mask.iter() {
                    ctx.check_cancelled()?;
                    let truth = self.connective(connective, left, right, batch, &RowMask::One(row), ctx)?;
                    truths.append_option(truth.iter().next().ok_or_else(row_missing)?);
                }
                return Ok(truths.finish());
            }
            result => result?,
        };
        // The right operand is read where the left one does not absorb.
        let demand = !&tested_bits(&first, absorbing);
        let active = filtered_mask(mask, &demand, ctx)?;
        if active.is_empty() {
            return Ok(first);
        }
        let second = self.operand(Some(connective), right, batch, &active, ctx)?;
        let second = if active.len() == len { second } else { expand_boolean(&demand, &second)? };
        Ok(kleene(&first, &second, and))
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
        let mut pieces = Vec::with_capacity(branches.len() + 1);
        for (test, value) in branches {
            if remaining.count_set_bits() == 0 {
                break;
            }
            let active = filtered_mask(mask, &remaining, ctx)?;
            let decisions = if let Some(operand) = operand {
                self.compare_candidate(Candidate::Equal, operand, test, batch, mask, &remaining, ctx)?
            } else {
                let test = self.eval_vector(test, batch, &active, ctx)?;
                case_truth(&test, active.len(), ctx)?
            };
            let taken = lift_bits(&remaining, tested_bits(&decisions, Definite::IsTrue).iter())?;
            remaining = &remaining & &!&taken;
            if taken.count_set_bits() > 0 {
                let rows = filtered_mask(mask, &taken, ctx)?;
                let value = self.eval_vector(value, batch, &rows, ctx)?;
                pieces.push(SelectedPiece::new(&taken, value, ctx)?);
            }
        }
        otherwise_rows = &otherwise_rows | &remaining;
        if otherwise_rows.count_set_bits() > 0 {
            let rows = filtered_mask(mask, &otherwise_rows, ctx)?;
            let value = self.eval_vector(otherwise, batch, &rows, ctx)?;
            pieces.push(SelectedPiece::new(&otherwise_rows, value, ctx)?);
        }
        merge_vectors(len, ty, pieces, ctx)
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
        let left = lhs.pick(&demand.set_indices().collect::<Vec<_>>(), ctx)?;
        if let Some(result) = compare_arrow(test.operator(), &left, &rhs, active.len(), ctx)? {
            return result.boolean(
                active.len(),
                ctx,
                "Comparison must return a boolean",
            );
        }
        let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(active.len());
        for pos in 0..active.len() {
            if pos & 0x3ff == 0 {
                ctx.check_cancelled()?;
            }
            let (left, right) = (left.read(pos)?, rhs.read(pos)?);
            let result = if is_null(&left) || is_null(&right) {
                None
            } else {
                match test {
                    Candidate::Equal => membership_comparison(&left, &right, ctx)?,
                    Candidate::AtLeast(order) => Some(order.compare(&left, &right, ctx.timezone)? != Ordering::Less),
                    Candidate::AtMost(order) => Some(order.compare(&left, &right, ctx.timezone)? != Ordering::Greater),
                }
            };
            builder.append_option(result);
        }
        Ok(builder.finish())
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
        let upper_rows = lift_bits(demand, lower.iter().map(|value| !truth::absorbs(true, value)))?;
        let upper =
            self.compare_candidate(Candidate::AtMost(order), lhs, high, batch, mask, &upper_rows, ctx)?;
        Ok(kleene(
            &expand_boolean(demand, &lower)?,
            &expand_boolean(&upper_rows, &upper)?,
            true,
        ))
    }
}

fn case_truth(value: &BatchValue, len: usize, ctx: &EvalContext<'_>) -> Result<BooleanArray> {
    if matches!(value.physical_type()?, DataType::Boolean | DataType::Null) {
        return value.boolean(len, ctx, "CASE requires a boolean condition");
    }
    let mut builder = BooleanBufferBuilder::new(len);
    for row in 0..len {
        if row & 0x3ff == 0 {
            ctx.check_cancelled()?;
        }
        builder.append(truth::tested(truth_of(&value.read(row)?), Definite::IsTrue));
    }
    Ok(BooleanArray::new(builder.finish(), None))
}

/// A boolean column's rows as word truths `(value, known)`, 64 rows a word: a NULL row is unknown.
fn truth_words(array: &BooleanArray) -> (Vec<u64>, Vec<u64>) {
    let value: Vec<u64> = array.values().bit_chunks().iter_padded().collect();
    let known = match array.nulls() {
        Some(nulls) => nulls.inner().bit_chunks().iter_padded().collect(),
        None => vec![!0u64; value.len()],
    };
    (value, known)
}

/// The boolean column of `len` rows of word truths.
fn truth_column(len: usize, value: Vec<u64>, known: Vec<u64>) -> BooleanArray {
    let nulls = NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(known), 0, len));
    BooleanArray::new(BooleanBuffer::new(Buffer::from_vec(value), 0, len), Some(nulls).filter(|n| n.null_count() > 0))
}

/// The rows of a boolean column that pass `test`, decided per word by verified `truth::test_words`.
fn tested_bits(array: &BooleanArray, test: Definite) -> BooleanBuffer {
    let (value, known) = truth_words(array);
    let words: Vec<u64> = value.iter().zip(&known).map(|(&value, &known)| truth::test_words(value, known, test)).collect();
    BooleanBuffer::new(Buffer::from_vec(words), 0, array.len())
}

/// `NOT` of a boolean column through verified `truth::not_words`: an unknown row stays unknown.
pub(super) fn negation(array: &BooleanArray) -> BooleanArray {
    let (value, known) = truth_words(array);
    let value: Vec<u64> = value.iter().zip(&known).map(|(&value, &known)| truth::not_words(value, known)).collect();
    truth_column(array.len(), value, known)
}

pub(super) fn lift_bits(
    active: &BooleanBuffer,
    mut bits: impl Iterator<Item = bool>,
) -> Result<BooleanBuffer> {
    let mut short = false;
    let lifted = BooleanBuffer::collect_bool(active.len(), |row| {
        active.value(row)
            && bits.next().unwrap_or_else(|| {
                short = true;
                false
            })
    });
    if short { Err(row_missing()) } else { Ok(lifted) }
}

fn expand_boolean(active: &BooleanBuffer, values: &BooleanArray) -> Result<BooleanArray> {
    let mut values = values.iter();
    let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(active.len());
    for present in active.iter() {
        builder.append_option(if present {
            values.next().ok_or_else(row_missing)?
        } else {
            None
        });
    }
    Ok(builder.finish())
}

/// `AND` (`and`) or `OR` of two boolean columns of one length, row by row through verified `truth::and_words` or
/// `truth::or_words`.
fn kleene(left: &BooleanArray, right: &BooleanArray, and: bool) -> BooleanArray {
    debug_assert_eq!(left.len(), right.len());
    let ((left_value, left_known), (right_value, right_known)) = (truth_words(left), truth_words(right));
    let connective: fn(u64, u64, u64, u64) -> (u64, u64) = if and { truth::and_words } else { truth::or_words };
    let (value, known): (Vec<u64>, Vec<u64>) = left_value.iter().zip(&left_known).zip(right_value.iter().zip(&right_known))
        .map(|((&lv, &lk), (&rv, &rk))| connective(lv, lk, rv, rk))
        .unzip();
    truth_column(left.len(), value, known)
}
