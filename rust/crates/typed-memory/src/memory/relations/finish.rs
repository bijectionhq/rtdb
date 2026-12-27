//! SQL expressions and windows over disclosed tuples. The physical inputs, scratch,
//! returned columns and final permutation all share the originating account.

use std::borrow::Cow;

use rtdb_typed::{
    model::{ColumnType, Value},
    query::{
        MeasureFragment, RunningMeasure,
        tuple_expr::{Kind, ScalarError, ScalarOp},
    },
    workspace::RetainedEntry,
};
use rtdb_value::window_target::{lag, lead, row_number};

use super::{
    Account, Groups, JoinedRow, Measure, OrderValue, Result, ResultOrder, Rows, ScalarExpr, checked_add_bytes,
    checked_mul_bytes, invalid,
};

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
        // At most three code points per lowercased scalar, at most four
        // UTF-8 bytes each. Allow the input and result to coexist.
        account.hold(checked_mul_bytes(bytes, if self.lowercase { 13 } else { 1 })?)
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
    use ScalarOp::{
        Add, And, CharacterLength, Coalesce, Divide, Eq, Ge, Gt, IsNull, Le, Lowercase, Lt, Multiply, Ne, Not,
        Or, Subtract,
    };
    Ok(match tree {
        ScalarExpr::Column(name) => match resolve(name) {
            Some(ColumnType::Int64) => Kind::Exact,
            Some(ColumnType::Utf8) => Kind::Utf8,
            Some(ColumnType::Bool) => Kind::Bool,
            _ => return Err(invalid("Unknown or unsupported input column")),
        },
        ScalarExpr::Literal(value) => {
            *literals = checked_add_bytes(*literals, value.heap_bytes() as u64)?;
            match value {
                Value::Null | Value::Utf8(_) | Value::Int64(_) | Value::Bool(_) => Kind::of_value(value),
                _ => return Err(invalid("Unsupported literal")),
            }
        }
        ScalarExpr::Apply { op, args } => {
            let mut kind = Kind::Null;
            for arg in args {
                kind = kind.or(infer(arg, resolve, literals, lowercase)?);
            }
            match op {
                IsNull => Kind::Bool,
                Eq | Ne | Lt | Le | Gt | Ge if kind != Kind::Open => Kind::Bool,
                And | Or | Not if kind.is_truth() => Kind::Bool,
                Lowercase if kind.compares(Kind::Utf8) => {
                    *lowercase = true;
                    Kind::Utf8
                }
                CharacterLength if kind.compares(Kind::Utf8) => Kind::Exact,
                Coalesce if kind != Kind::Open => kind,
                Add | Subtract | Multiply | Divide if kind.compares(Kind::Exact) => Kind::Exact,
                _ => return Err(invalid("Incompatible scalar operands")),
            }
        }
        _ => return Err(invalid("Unsupported relation expression")),
    })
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
        MeasureFragment::IntegerSum(sum) => i64::try_from(*sum)
            .map(Value::Int64)
            .map(Cow::Owned)
            .map_err(|_| invalid("SUM exceeds Int64")),
    }
}

impl Groups {
    /// Key slots first, followed by measure slots, both in request order.
    pub fn column(&self, slot: usize) -> Result<ResultColumn> {
        collect(&self.account, self.groups.iter().map(|group| {
            if let Some(key) = group.key.get(slot) { return Ok(Cow::Borrowed(key)); }
            narrow(group.measures.get(slot - group.key.len()).ok_or_else(|| invalid("Missing aggregate"))?)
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
    i64::try_from(n).map(Value::Int64).map_err(|_| invalid("Window number exceeds Int64"))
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
            let mut upper = lower + 1;
            if let Some(name) = &spec.partition {
                let partition = field(&self.rows[order.rows[lower]], name);
                while upper < count && field(&self.rows[order.rows[upper]], name) == partition {
                    upper += 1;
                }
            } else {
                upper = count;
            }
            self.partition(spec, &order.rows[lower..upper], &mut values)?;
            lower = upper;
        }
        Ok(ResultColumn(RetainedEntry::from_hold(values, held)))
    }

    fn partition(&self, spec: &Window, rows: &[usize], out: &mut [Value]) -> Result<()> {
        let mut budget = self.account.scoped_admission();
        let mut reduction = spec.function.reduction();
        let mut start = 0;
        let mut dense = 0;
        while start < rows.len() {
            let peer = field(&self.rows[rows[start]], &spec.order);
            let mut end = start + 1;
            while end < rows.len() && field(&self.rows[rows[end]], &spec.order) == peer {
                end += 1;
            }
            dense += 1;
            if let Some((name, fold)) = &mut reduction {
                for &index in &rows[start..end] {
                    let value = match name {
                        Some(name) => argument(&self.rows[index], name)?,
                        None => &Value::Null,
                    };
                    fold.push(value, &mut budget)?;
                }
                let answer = narrow(&fold.current())?.into_owned();
                for &index in &rows[start..end] { out[index] = answer.clone(); }
            } else {
                for i in start..end {
                    let target = |at: Option<u64>, name: &str| -> Result<Value> {
                        match at {
                            Some(j) => Ok(argument(&self.rows[rows[j as usize]], name)?.clone()),
                            None => Ok(Value::Null),
                        }
                    };
                    out[rows[i]] = match &spec.function {
                        WindowFunction::RowNumber => number(row_number(0, i as u64))?,
                        WindowFunction::Rank => number(row_number(0, start as u64))?,
                        WindowFunction::DenseRank => number(dense)?,
                        WindowFunction::Lag(name) => target(lag(0, i as u64, 1), name)?,
                        WindowFunction::Lead(name) => target(lead(rows.len() as u64, i as u64, 1), name)?,
                        _ => return Err(invalid("Missing window reduction")),
                    };
                }
            }
            start = end;
        }
        Ok(())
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
