//! SQL expressions and windows over disclosed tuples. The physical inputs, scratch,
//! returned columns and final permutation all share the originating account.

use std::borrow::Cow;

use rtdb_typed::{
    model::{ColumnType, Value},
    query::{
        MeasureFragment, RunningMeasure,
        tuple_expr::{Kind, ScalarError, ScalarOp},
    },
    workspace::{HoldAdmission, RetainedEntry},
};
use rtdb_scalar::window_target::{lag, lead, row_number};

use super::{
    Account, Groups, JoinedRow, Measure, OrderValue, Result, ResultOrder, Rows, ScalarExpr, checked_add_bytes,
    checked_mul_bytes, invalid,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod finish_step;
use finish_step::{self as step, Demand, Slot, Typed};

/// An immutable projection retaining its share of statement workspace.
pub struct ResultColumn(RetainedEntry<Vec<Value>>);

impl ResultColumn {
    pub fn as_slice(&self) -> &[Value] { self.0.get() }
}

fn field<'a>(row: &'a JoinedRow, name: &str) -> &'a Value {
    row.get(name).unwrap_or(&Value::Null)
}

/// The small SQL domain admitted by the passive row operator. Type checks
/// apply to the entire expression before evaluating even an empty input.
pub struct Expression {
    tree: ScalarExpr<String>,
    kind: Kind,
    literal_bytes: u64,
    inputs: Vec<String>,
    lowercase: bool,
}

impl Expression {
    pub fn bind(tree: ScalarExpr<String>, resolve: impl Fn(&str) -> Option<ColumnType>) -> Result<Self> {
        tree.check().map_err(ScalarError::into_anomaly)?;
        let mut literal_bytes = 0;
        let mut lowercase = false;
        let kind = infer(&tree, &resolve, &mut literal_bytes, &mut lowercase)?;
        let inputs = tree.columns().into_iter().cloned().collect();
        Ok(Self { tree, kind, literal_bytes, inputs, lowercase })
    }

    pub(super) fn is_truth(&self) -> bool { self.kind.is_truth() }

    fn scratch(&self, row: &JoinedRow, account: &Account) -> Result<super::Hold> {
        let bytes = self.inputs.iter().try_fold(self.literal_bytes, |total, name| {
            checked_add_bytes(total, field(row, name).heap_bytes() as u64)
        })?;
        account.hold(checked_mul_bytes(bytes, step::byte_factor(self.lowercase))?)
    }

    fn evaluate(&self, row: &JoinedRow, account: &Account) -> Result<Value> {
        let _scratch = self.scratch(row, account)?;
        self.tree.eval(&|name| field(row, name)).map_err(ScalarError::into_anomaly)
    }

    pub(super) fn accepts(&self, row: &JoinedRow, account: &Account) -> Result<bool> {
        let _scratch = self.scratch(row, account)?;
        self.tree.holds(&|name| field(row, name)).map_err(ScalarError::into_anomaly)
    }
}

fn infer(
    tree: &ScalarExpr<String>, resolve: &impl Fn(&str) -> Option<ColumnType>, literals: &mut u64, lowercase: &mut bool,
) -> Result<Kind> {
    Ok(match tree {
        ScalarExpr::Column(name) => column_kind(resolve(name))?,
        ScalarExpr::Literal(value) => {
            *literals = checked_add_bytes(*literals, value.heap_bytes() as u64)?;
            literal_kind(value)?
        }
        ScalarExpr::Apply { op, args } => {
            let mut kind = Kind::Null;
            for arg in args {
                kind = kind.or(infer(arg, resolve, literals, lowercase)?);
            }
            applied_kind(op, kind, lowercase)?
        }
        _ => return Err(invalid("Unsupported relation expression")),
    })
}

fn column_kind(column: Option<ColumnType>) -> Result<Kind> {
    match column {
        Some(ColumnType::Int64) => Ok(Kind::Exact),
        Some(ColumnType::Utf8) => Ok(Kind::Utf8),
        Some(ColumnType::Bool) => Ok(Kind::Bool),
        _ => Err(invalid("Unknown or unsupported input column")),
    }
}

fn literal_kind(value: &Value) -> Result<Kind> {
    match value {
        Value::Null | Value::Utf8(_) | Value::Int64(_) | Value::Bool(_) => Ok(Kind::of_value(value)),
        _ => Err(invalid("Unsupported literal")),
    }
}

/// What an operator asks of its operands, or `None` for one that the relation does not admit.
fn demand(op: &ScalarOp) -> Option<Demand> {
    use ScalarOp::{
        Add, And, CharacterLength, Coalesce, Divide, Eq, Ge, Gt, IsNull, Le, Lowercase, Lt, Multiply, Ne, Not,
        Or, Subtract,
    };
    match op {
        IsNull => Some(Demand::Nothing),
        Eq | Ne | Lt | Le | Gt | Ge => Some(Demand::Comparable),
        And | Or | Not => Some(Demand::Truth),
        Lowercase => Some(Demand::Folded),
        CharacterLength => Some(Demand::Counted),
        Coalesce => Some(Demand::Same),
        Add | Subtract | Multiply | Divide => Some(Demand::Exact),
        _ => None,
    }
}

/// The kind of an operator over operands of `kind`. Records an operator that lowercases.
fn applied_kind(op: &ScalarOp, kind: Kind, lowercase: &mut bool) -> Result<Kind> {
    let refused = || invalid("Incompatible scalar operands");
    let demand = demand(op).ok_or_else(refused)?;
    match step::typed(
        demand, kind != Kind::Open, kind.is_truth(), kind.compares(Kind::Utf8), kind.compares(Kind::Exact),
    ) {
        Typed::Truth => Ok(Kind::Bool),
        Typed::Text => {
            *lowercase = true;
            Ok(Kind::Utf8)
        }
        Typed::Exact => Ok(Kind::Exact),
        Typed::Same => Ok(kind),
        Typed::Refused => Err(refused()),
    }
}

fn collect<'a>(account: &Account, input: impl ExactSizeIterator<Item = Result<Cow<'a, Value>>>) -> Result<ResultColumn> {
    let mut held = account.hold(checked_mul_bytes(input.len() as u64, size_of::<Value>() as u64)?)?;
    let mut values = Vec::with_capacity(input.len());
    for cell in input {
        let value = cell?;
        held.grow(value.heap_bytes() as u64)?;
        values.push(value.into_owned());
    }
    Ok(ResultColumn(RetainedEntry::from_hold(values, held)))
}

fn narrow(fragment: &MeasureFragment) -> Result<Cow<'_, Value>> {
    match fragment {
        MeasureFragment::Value(v) => Ok(Cow::Borrowed(v)),
        MeasureFragment::IntegerSum(sum) => step::int64_sum(*sum)
            .map(Value::Int64)
            .map(Cow::Owned)
            .ok_or_else(|| invalid("SUM exceeds Int64")),
    }
}

impl Groups {
    /// Key slots first, followed by measure slots, both in request order.
    pub fn column(&self, slot: usize) -> Result<ResultColumn> {
        let missing = || invalid("Missing aggregate");
        collect(&self.account, self.groups.iter().map(|group| match step::slot_of(slot, group.key.len()) {
            Slot::Key => group.key.get(slot).map(Cow::Borrowed).ok_or_else(missing),
            Slot::Measure(at) => narrow(group.measures.get(at).ok_or_else(missing)?),
        }))
    }
}

fn key(value: &Value) -> Result<OrderValue<'_>> {
    Ok(match value {
        Value::Null => OrderValue::Null,
        Value::Int64(n) => OrderValue::Int(*n),
        Value::Utf8(s) => OrderValue::Text(s),
        Value::Bool(b) => OrderValue::Bool(*b),
        _ => return Err(invalid("Unsupported ordering value")),
    })
}

impl ResultOrder {
    pub fn refine_column(&mut self, values: &ResultColumn, descending: bool) -> Result<()> {
        self.refine(values.as_slice().iter().map(key), descending)
    }
}

pub struct Window {
    pub partition: Option<String>,
    pub order: String,
    pub descending: bool,
    pub function: WindowFunction,
}

pub enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    Lag(String),
    Lead(String),
    Aggregate(Measure),
    CountNonNull(String),
}

impl WindowFunction {
    fn reduction(&self) -> Option<(Option<&str>, RunningMeasure)> {
        match self {
            Self::Aggregate(measure) => {
                let name = match measure {
                    Measure::Count => None,
                    Measure::Sum(name) | Measure::Min(name) | Measure::Max(name) => Some(name.as_str()),
                };
                Some((name, RunningMeasure::new(measure)))
            }
            Self::CountNonNull(name) => Some((Some(name), RunningMeasure::count_non_null())),
            _ => None,
        }
    }
}

fn argument<'a>(row: &'a JoinedRow, name: &str) -> Result<&'a Value> {
    match field(row, name) {
        v @ (Value::Null | Value::Int64(_)) => Ok(v),
        _ => Err(invalid("Expected Int64 window argument")),
    }
}

fn number(n: u64) -> Result<Value> {
    step::int64_number(n).map(Value::Int64).ok_or_else(|| invalid("Window number exceeds Int64"))
}

impl Rows {
    pub fn evaluate(&self, expr: &Expression) -> Result<ResultColumn> {
        collect(&self.account, self.rows.iter().map(|row| expr.evaluate(row, &self.account).map(Cow::Owned)))
    }

    pub fn column(&self, name: &str) -> Result<ResultColumn> {
        collect(&self.account, self.rows.iter().map(|row| Ok(Cow::Borrowed(field(row, name)))))
    }

    pub fn refine(&self, order: &mut ResultOrder, name: &str, descending: bool) -> Result<()> {
        order.refine(self.rows.iter().map(|row| key(field(row, name))), descending)
    }

    /// RANGE UNBOUNDED PRECEDING through CURRENT ROW. Sorting is stable.
    /// Scatter by input ordinal so duplicate tuples retain distinct identities.
    pub fn window(&self, spec: &Window) -> Result<ResultColumn> {
        let count = self.rows.len();
        let held = self.account.hold(checked_mul_bytes(count as u64, size_of::<Value>() as u64)?)?;
        let mut order = ResultOrder::new(self.account.clone(), count)?;
        order.refine(self.rows.iter().map(|row| match field(row, &spec.order) {
            Value::Int64(n) => Ok(OrderValue::Int(*n)),
            _ => Err(invalid("Expected non-null Int64 window order key")),
        }), spec.descending)?;
        if let Some(name) = &spec.partition {
            self.refine(&mut order, name, false)?;
        }
        let mut values = vec![Value::Null; count];
        let mut lower = 0;
        while lower < count {
            let upper = match &spec.partition {
                Some(name) => self.alike_end(&order.rows, lower, name),
                None => count,
            };
            self.partition(spec, &order.rows[lower..upper], &mut values)?;
            lower = upper;
        }
        Ok(ResultColumn(RetainedEntry::from_hold(values, held)))
    }

    /// The end of the run of `rows` from `start` that have the value of its first row in the column `name`.
    fn alike_end(&self, rows: &[usize], start: usize, name: &str) -> usize {
        let first = field(&self.rows[rows[start]], name);
        step::run_end(rows.len(), start, rows[start + 1..].iter().position(|&row| field(&self.rows[row], name) != first))
    }

    fn partition(&self, spec: &Window, rows: &[usize], out: &mut [Value]) -> Result<()> {
        let mut budget = self.account.scoped_admission();
        let mut reduction = spec.function.reduction();
        let mut start = 0;
        let mut dense = 0;
        while start < rows.len() {
            let end = self.alike_end(rows, start, &spec.order);
            dense = step::next_rank(dense);
            match &mut reduction {
                Some((name, fold)) => self.fold_peers(*name, fold, &rows[start..end], &mut budget, out)?,
                None => {
                    for i in start..end { out[rows[i]] = self.placed(&spec.function, rows, i, start, dense)?; }
                }
            }
            start = end;
        }
        Ok(())
    }

    /// Adds the peers to the running measure, and gives each of them its value behind the last one.
    fn fold_peers(
        &self, name: Option<&str>, fold: &mut RunningMeasure, peers: &[usize], budget: &mut HoldAdmission, out: &mut [Value],
    ) -> Result<()> {
        for &index in peers {
            let value = match name {
                Some(name) => argument(&self.rows[index], name)?,
                None => &Value::Null,
            };
            fold.push(value, budget)?;
        }
        let answer = narrow(&fold.current())?.into_owned();
        for &index in peers { out[index] = answer.clone(); }
        Ok(())
    }

    /// The value of the row at `i` of its partition, whose first peer is at `start`.
    fn placed(&self, function: &WindowFunction, rows: &[usize], i: usize, start: usize, dense: u64) -> Result<Value> {
        match function {
            WindowFunction::RowNumber => number(row_number(0, i as u64)),
            WindowFunction::Rank => number(row_number(0, start as u64)),
            WindowFunction::DenseRank => number(dense),
            WindowFunction::Lag(name) => self.target(rows, lag(0, i as u64, 1), name),
            WindowFunction::Lead(name) => self.target(rows, lead(rows.len() as u64, i as u64, 1), name),
            _ => Err(invalid("Missing window reduction")),
        }
    }

    fn target(&self, rows: &[usize], at: Option<u64>, name: &str) -> Result<Value> {
        match at {
            Some(j) => Ok(argument(&self.rows[rows[j as usize]], name)?.clone()),
            None => Ok(Value::Null),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Account, ColumnType, Expression, Measure, Result, Rows, ScalarExpr, ScalarOp, Value, Window, WindowFunction};
    use Value::{Int64, Null, Utf8};

    fn sample(account: &Account, input: &[(i64, i64, Value)]) -> Rows {
        let rows = input.iter().map(|(p, k, v)| {
            [("p".into(), Int64(*p)), ("k".into(), Int64(*k)), ("v".into(), v.clone())].into()
        }).collect();
        Rows { rows, budget: account.scoped_admission(), account: account.clone() }
    }

    fn spec(function: WindowFunction) -> Window {
        Window { partition: Some("p".into()), order: "k".into(), descending: false, function }
    }

    #[test]
    fn peers_scatter_navigation_and_share_the_result_account() -> Result<()> {
        let account = Account::new(4096);
        let rows = sample(&account, &[(1, 2, Null), (2, 1, Int64(9)), (1, 1, Int64(3)), (1, 1, Int64(4))]);
        let sum = spec(WindowFunction::Aggregate(Measure::Sum("v".into())));
        let answer = rows.window(&sum)?;
        assert_eq!(answer.as_slice(), [Int64(7), Int64(9), Int64(7), Int64(7)]);
        let previous = rows.window(&spec(WindowFunction::Lag("v".into())))?;
        assert_eq!(previous.as_slice(), [Int64(4), Null, Null, Int64(3)]);
        let remaining = account.hold(account.remaining())?;
        assert!(rows.window(&sum).is_err());
        assert!(rows.column("v").is_err());
        drop((answer, previous, remaining));
        assert_eq!(account.charged(), 0);
        Ok(())
    }

    #[test]
    fn narrow_once_per_peer_group_and_release_on_refusal() -> Result<()> {
        let account = Account::new(4096);
        let sum = spec(WindowFunction::Aggregate(Measure::Sum("v".into())));
        let input = [(1, 1, Int64(i64::MAX)), (1, 1, Int64(1)), (1, 1, Int64(-1))];
        assert!(sample(&account, &input[..2]).window(&sum).is_err());
        assert_eq!(account.charged(), 0);
        let answer = sample(&account, &input).window(&sum)?;
        assert_eq!(answer.as_slice(), [Int64(i64::MAX), Int64(i64::MAX), Int64(i64::MAX)]);
        Ok(())
    }

    #[test]
    fn scalar_text_scratch_and_retained_values_share_the_statement_account() -> Result<()> {
        let account = Account::new(4096);
        let rows = sample(&account, &[(1, 1, Utf8("É".into())), (1, 2, Null)]);
        let lower = ScalarExpr::Apply { op: ScalarOp::Lowercase, args: vec![ScalarExpr::Column("v".into())] };
        let expr = Expression::bind(lower.clone(), |_| Some(ColumnType::Utf8))?;
        let lengths = Expression::bind(
            ScalarExpr::Apply { op: ScalarOp::CharacterLength, args: vec![lower] },
            |_| Some(ColumnType::Utf8),
        )?;
        let answer = rows.evaluate(&expr)?;
        assert_eq!(answer.as_slice(), [Utf8("é".into()), Null]);
        assert_eq!(rows.evaluate(&lengths)?.as_slice(), [Int64(1), Null]);
        drop(answer);
        assert_eq!(account.charged(), 0);
        let leave_slots = account.hold(account.remaining() - 2 * size_of::<Value>() as u64)?;
        assert!(rows.evaluate(&expr).is_err());
        drop(leave_slots);
        assert_eq!(account.charged(), 0);
        Ok(())
    }
}
