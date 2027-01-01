//! Comprehensive unit and randomized differential equivalence tests for the
//! four vectorized Arrow operator fast paths:
//! 1. Vectorized columnar filter evaluation (`vectorized_filter.rs`)
//! 2. Vectorized columnar aggregations and primitive `GROUP BY` (`vectorized_agg.rs`)
//! 3. Vectorized bounded Top-K sort (`sort/top_k.rs`)
//! 4. Vectorized primitive hash-join build & probe (`vectorized_join.rs`)

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, NullArray, StringArray,
    TimestampMicrosecondArray,
};
use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchCursor, BatchWork, Column, ColumnBatch, SelectedColumn};
use rtdb_eval::Program;
use rtdb_plan::{
    AggregateExpr, AggregateFunction, BinaryOp, ColumnId, Expr, Field, JoinKind, NamedExpr,
    Relation, RelationNode, Schema, SortExpr, UnaryOp,
};
use rtdb_storage_encoding::id::{StatsSeed, TableIids};
use {rtdb_value::{
    error::Result,
    float_order::f64_key,
}, rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType, TimeUnit},
    order::{Direction, OrderKey},
    value::Value,
    zone::ZoneId,
}};
use tokio_util::sync::CancellationToken;

use super::aggregate::AggregateCursor;
use super::aggregate::fixtures::{TestExecution, TestOptions};
use super::batch_join::{BatchJoin, JoinWork, ProbeInput, key_order};
use super::join_filters::JoinProbe;
use super::join_key::JoinLayout;
use super::keys::KeyWork;
use super::expressions::BatchFilter;
use super::morsel::MorselConfig;
use super::sort::BatchSort;
use super::spill::{SpillFile, SpillReader, SpillRegion, SpillWriter};
use super::vectorized_filter::{
    try_eval_predicate_selection, try_eval_predicate_selection_with_config, try_eval_truth,
    try_eval_truth_with_config,
};
use super::{BatchInput, EmittedRelation};

// ============================================================================
// Shared helpers & deterministic PRNG
// ============================================================================

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

fn plan_field(id: u32, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: ColumnId(id),
        name: name.into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type,
    }
}

fn arrow_col(name: &str, array: ArrayRef, logical: LogicalType) -> Column {
    let field = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
    Column::Arrow { array, field, logical: Some(logical) }
}

fn make_batch(columns: Vec<Column>, len: usize, memory: &Arc<MemoryBudget>) -> ColumnBatch {
    let charge = memory.reserve(4096).unwrap();
    ColumnBatch::settled(columns, len, charge).unwrap()
}

fn collect_rows(batches: &[ColumnBatch]) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.len {
            let row = batch.columns.iter().map(|c| c.value(r).unwrap()).collect();
            rows.push(row);
        }
    }
    rows
}

fn assert_value_bit_eq(actual: &Value, expected: &Value, context: &str) {
    match (actual, expected) {
        (Value::F64(a), Value::F64(b)) => {
            assert_eq!(
                a.to_bits(),
                b.to_bits(),
                "{context}: f64 bit mismatch: actual={a:?} ({:#x}) vs expected={b:?} ({:#x})",
                a.to_bits(),
                b.to_bits()
            );
        }
        (Value::F32(a), Value::F32(b)) => {
            assert_eq!(
                a.to_bits(),
                b.to_bits(),
                "{context}: f32 bit mismatch: actual={a:?} vs expected={b:?}"
            );
        }
        _ => assert_eq!(actual, expected, "{context}"),
    }
}

fn assert_rows_bit_eq(actual: &[Vec<Value>], expected: &[Vec<Value>], context: &str) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{context}: row count mismatch: actual={} vs expected={}",
        actual.len(),
        expected.len()
    );
    for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(a.len(), e.len(), "{context} row {i}: column count mismatch");
        for (c, (av, ev)) in a.iter().zip(e.iter()).enumerate() {
            assert_value_bit_eq(av, ev, &format!("{context} row {i} col {c}"));
        }
    }
}

struct VecBatches(VecDeque<ColumnBatch>);

#[async_trait]
impl BatchCursor for VecBatches {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        Ok(self.0.pop_front())
    }
}

async fn drain_cursor(mut cursor: impl BatchCursor) -> Result<Vec<ColumnBatch>> {
    let mut out = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        if batch.len > 0 {
            out.push(batch);
        }
    }
    Ok(out)
}

// ============================================================================
// 1. Vectorized Filter Differential Tests
// ============================================================================

fn assert_filter_equiv(
    expr: &Expr,
    schema: &Schema,
    batch: &ColumnBatch,
    exec: &TestExecution,
    expect_fast_path: bool,
    label: &str,
) {
    let program = Program::bind_builtin(expr, schema).unwrap();
    let vec_truth = try_eval_truth(&program, batch, &exec.expressions).unwrap();
    let vec_sel = try_eval_predicate_selection(&program, batch, &exec.expressions).unwrap();
    if expect_fast_path {
        assert!(vec_truth.is_some(), "{label}: expected vectorized truth fast path");
        assert!(vec_sel.is_some(), "{label}: expected vectorized selection fast path");
    } else {
        assert!(vec_truth.is_none(), "{label}: expected fallback on truth");
        assert!(vec_sel.is_none(), "{label}: expected fallback on selection");
    }
    let ref_truth = exec.expressions.eval_program_truth_fallback(&program, batch).unwrap();
    let ref_sel = exec.expressions.eval_program_selection_fallback(&program, batch).unwrap();

    if let Some(vt) = vec_truth {
        assert_eq!(vt, ref_truth, "{label}: 3-valued truth mismatch");
    }
    if let Some(vs) = vec_sel {
        assert_eq!(vs.count(), ref_sel.count(), "{label}: selection count mismatch");
        for row in 0..batch.len {
            assert_eq!(vs.contains(row), ref_sel.contains(row), "{label}: selection bit mismatch at row {row}");
        }
    }
    // Also verify the public entry point agrees with reference.
    let pub_sel = exec.expressions.eval_program_selection(&program, batch).unwrap();
    assert_eq!(pub_sel.count(), ref_sel.count(), "{label}: public selection count mismatch");
    for row in 0..batch.len {
        assert_eq!(pub_sel.contains(row), ref_sel.contains(row), "{label}: public selection mismatch at row {row}");
    }
}

#[test]
fn vectorized_filter_matches_reference_across_types_nulls_floats_and_3vl() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let ts_ty = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
    .maybe();

    let fields = vec![
        plan_field(0, "i1", LogicalType::Scalar(ScalarType::I64).maybe()),
        plan_field(1, "i2", LogicalType::Scalar(ScalarType::I64).maybe()),
        plan_field(2, "f1", LogicalType::Scalar(ScalarType::F64).maybe()),
        plan_field(3, "f2", LogicalType::Scalar(ScalarType::F64).maybe()),
        plan_field(4, "b1", LogicalType::Scalar(ScalarType::Bool).maybe()),
        plan_field(5, "b2", LogicalType::Scalar(ScalarType::Bool).maybe()),
        plan_field(6, "s1", LogicalType::Scalar(ScalarType::Utf8).maybe()),
        plan_field(7, "s2", LogicalType::Scalar(ScalarType::Utf8).maybe()),
        plan_field(8, "bin1", LogicalType::Scalar(ScalarType::Binary).maybe()),
        plan_field(9, "ts1", ts_ty.clone()),
        plan_field(10, "all_null", LogicalType::Null),
    ];
    let schema = Schema::new(fields.clone()).unwrap();

    // Non-64-aligned batch length (71 rows) with NULLs, -0.0, +0.0, NaN, -NaN, inf, empty strings.
    let neg_nan = f64::from_bits(0xfff8_0000_0000_0007);
    let len = 71;
    let mut i1_vals = Vec::with_capacity(len);
    let mut i2_vals = Vec::with_capacity(len);
    let mut f1_vals = Vec::with_capacity(len);
    let mut f2_vals = Vec::with_capacity(len);
    let mut b1_vals = Vec::with_capacity(len);
    let mut b2_vals = Vec::with_capacity(len);
    let mut s1_vals = Vec::with_capacity(len);
    let mut s2_vals = Vec::with_capacity(len);
    let mut bin_vals: Vec<Option<&[u8]>> = Vec::with_capacity(len);
    let mut ts_vals = Vec::with_capacity(len);

    let float_pool = [
        None,
        Some(f64::NEG_INFINITY),
        Some(-10.5),
        Some(-0.0),
        Some(0.0),
        Some(1.5),
        Some(f64::INFINITY),
        Some(f64::NAN),
        Some(neg_nan),
    ];
    let str_pool = [None, Some(""), Some("a"), Some("ab"), Some("b"), Some("long_prefix_12345")];
    let bin_pool: [Option<&[u8]>; 4] = [None, Some(b""), Some(b"\x00\xff"), Some(b"xyz")];

    for r in 0..len {
        i1_vals.push(if r % 5 == 0 { None } else { Some((r as i64) - 20) });
        i2_vals.push(if r % 7 == 0 { None } else { Some((r as i64 % 9) - 4) });
        f1_vals.push(float_pool[r % float_pool.len()]);
        f2_vals.push(float_pool[(r * 3 + 1) % float_pool.len()]);
        b1_vals.push(match r % 3 { 0 => Some(true), 1 => Some(false), _ => None });
        b2_vals.push(match (r / 3) % 3 { 0 => Some(true), 1 => Some(false), _ => None });
        s1_vals.push(str_pool[r % str_pool.len()]);
        s2_vals.push(str_pool[(r * 2 + 1) % str_pool.len()]);
        bin_vals.push(bin_pool[r % bin_pool.len()]);
        ts_vals.push(if r % 6 == 0 { None } else { Some(1_700_000_000_000_000 + (r as i64) * 1000) });
    }

    let batch = make_batch(
        vec![
            arrow_col("i1", Arc::new(Int64Array::from(i1_vals)), fields[0].data_type.clone()),
            arrow_col("i2", Arc::new(Int64Array::from(i2_vals)), fields[1].data_type.clone()),
            arrow_col("f1", Arc::new(Float64Array::from(f1_vals)), fields[2].data_type.clone()),
            arrow_col("f2", Arc::new(Float64Array::from(f2_vals)), fields[3].data_type.clone()),
            arrow_col("b1", Arc::new(BooleanArray::from(b1_vals)), fields[4].data_type.clone()),
            arrow_col("b2", Arc::new(BooleanArray::from(b2_vals)), fields[5].data_type.clone()),
            arrow_col("s1", Arc::new(StringArray::from(s1_vals)), fields[6].data_type.clone()),
            arrow_col("s2", Arc::new(StringArray::from(s2_vals)), fields[7].data_type.clone()),
            arrow_col("bin1", Arc::new(BinaryArray::from(bin_vals)), fields[8].data_type.clone()),
            arrow_col(
                "ts1",
                Arc::new(TimestampMicrosecondArray::from(ts_vals).with_timezone("UTC")),
                ts_ty.clone(),
            ),
            arrow_col("all_null", Arc::new(NullArray::new(len)), LogicalType::Null),
        ],
        len,
        mem,
    );

    let ops = [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq];

    // Int64 col-vs-lit, lit-vs-col, col-vs-col
    for op in ops {
        assert_filter_equiv(&Expr::binary(op, fields[0].expression(), Expr::Literal(Value::I64(0))), &schema, &batch, &exec, true, "i64 col op lit");
        assert_filter_equiv(&Expr::binary(op, Expr::Literal(Value::I64(5)), fields[0].expression()), &schema, &batch, &exec, true, "i64 lit op col");
        assert_filter_equiv(&Expr::binary(op, fields[0].expression(), fields[1].expression()), &schema, &batch, &exec, true, "i64 col op col");
    }

    // Float64 with -0.0, +0.0, NaN, finite, NULL
    for lit in [Value::F64(-0.0), Value::F64(0.0), Value::F64(f64::NAN), Value::F64(1.5), Value::Null] {
        for op in ops {
            assert_filter_equiv(&Expr::binary(op, fields[2].expression(), Expr::Literal(lit.clone())), &schema, &batch, &exec, true, "f64 col op lit");
        }
    }
    for op in ops {
        assert_filter_equiv(&Expr::binary(op, fields[2].expression(), fields[3].expression()), &schema, &batch, &exec, true, "f64 col op col");
    }

    // Boolean, Utf8, Binary, Timestamp, all-NULL
    for op in ops {
        assert_filter_equiv(&Expr::binary(op, fields[4].expression(), Expr::Literal(Value::Bool(true))), &schema, &batch, &exec, true, "bool col op lit");
        assert_filter_equiv(&Expr::binary(op, fields[4].expression(), fields[5].expression()), &schema, &batch, &exec, true, "bool col op col");
        assert_filter_equiv(&Expr::binary(op, fields[6].expression(), Expr::Literal(Value::Utf8("ab".into()))), &schema, &batch, &exec, true, "utf8 col op lit");
        assert_filter_equiv(&Expr::binary(op, fields[6].expression(), fields[7].expression()), &schema, &batch, &exec, true, "utf8 col op col");
        assert_filter_equiv(&Expr::binary(op, fields[8].expression(), Expr::Literal(Value::Binary(b"\x00\xff".to_vec()))), &schema, &batch, &exec, true, "bin col op lit");
        assert_filter_equiv(
            &Expr::binary(op, fields[9].expression(), Expr::Literal(Value::instant(1_700_000_000_020_000, TimeUnit::Microsecond, "UTC"))),
            &schema, &batch, &exec, true, "ts col op lit",
        );
    }

    // Exhaustive 3-valued AND / OR / NOT / IS NULL / IS NOT NULL / IS TRUE / IS FALSE / IS UNKNOWN
    for unary in [UnaryOp::Not, UnaryOp::IsNull, UnaryOp::IsNotNull, UnaryOp::IsTrue, UnaryOp::IsFalse, UnaryOp::IsUnknown] {
        assert_filter_equiv(&Expr::unary(unary, fields[4].expression()), &schema, &batch, &exec, true, "unary on bool");
    }
    assert_filter_equiv(&Expr::unary(UnaryOp::IsNull, fields[10].expression()), &schema, &batch, &exec, true, "is null on NullArray");
    assert_filter_equiv(&Expr::unary(UnaryOp::IsNotNull, fields[10].expression()), &schema, &batch, &exec, true, "is not null on NullArray");
    assert_filter_equiv(&Expr::binary(BinaryOp::And, fields[4].expression(), fields[5].expression()), &schema, &batch, &exec, true, "3vl AND");
    assert_filter_equiv(&Expr::binary(BinaryOp::Or, fields[4].expression(), fields[5].expression()), &schema, &batch, &exec, true, "3vl OR");

    // IN and NOT IN (empty, small, large > 8, with NULL, with -0.0 and NaN)
    let large_i64_set: Vec<Expr> = (0..12).map(|v| Expr::Literal(Value::I64(v * 3 - 10))).collect();
    let mut large_with_null = large_i64_set.clone();
    large_with_null.push(Expr::Literal(Value::Null));
    for negated in [false, true] {
        assert_filter_equiv(&Expr::In { expr: Box::new(fields[0].expression()), values: vec![], negated }, &schema, &batch, &exec, true, "i64 empty IN");
        assert_filter_equiv(&Expr::In { expr: Box::new(fields[0].expression()), values: vec![Expr::Literal(Value::I64(-10)), Expr::Literal(Value::I64(5))], negated }, &schema, &batch, &exec, true, "i64 small IN");
        assert_filter_equiv(&Expr::In { expr: Box::new(fields[0].expression()), values: large_i64_set.clone(), negated }, &schema, &batch, &exec, true, "i64 large IN");
        assert_filter_equiv(&Expr::In { expr: Box::new(fields[0].expression()), values: large_with_null.clone(), negated }, &schema, &batch, &exec, true, "i64 large IN with NULL");
        assert_filter_equiv(
            &Expr::In {
                expr: Box::new(fields[2].expression()),
                values: vec![Expr::Literal(Value::F64(0.0)), Expr::Literal(Value::F64(f64::NAN)), Expr::Literal(Value::Null)],
                negated,
            },
            &schema, &batch, &exec, true, "f64 IN with 0.0, NaN, NULL",
        );
        let nan = Expr::Literal(Value::F64(f64::from_bits(0x7ff8_0000_0000_0123)));
        for numbers in [0, 12] {
            let values = (0..numbers).map(|value| Expr::Literal(Value::F64(f64::from(value) + 0.5))).chain([nan.clone()]).collect();
            assert_filter_equiv(&Expr::In { expr: Box::new(fields[2].expression()), values, negated }, &schema, &batch, &exec, true, "f64 IN with one NaN pattern");
        }
        assert_filter_equiv(
            &Expr::In {
                expr: Box::new(fields[6].expression()),
                values: vec![Expr::Literal(Value::Utf8("a".into())), Expr::Literal(Value::Utf8("".into())), Expr::Literal(Value::Null)],
                negated,
            },
            &schema, &batch, &exec, true, "utf8 IN with NULL",
        );
    }

    // Compound predicate tree
    let compound = Expr::binary(
        BinaryOp::Or,
        Expr::binary(
            BinaryOp::And,
            Expr::binary(BinaryOp::Gt, fields[0].expression(), Expr::Literal(Value::I64(-5))),
            Expr::unary(UnaryOp::Not, Expr::binary(BinaryOp::Lt, fields[2].expression(), Expr::Literal(Value::F64(0.0)))),
        ),
        Expr::binary(
            BinaryOp::And,
            Expr::unary(UnaryOp::IsNotNull, fields[6].expression()),
            Expr::In {
                expr: Box::new(fields[6].expression()),
                values: vec![Expr::Literal(Value::Utf8("a".into())), Expr::Literal(Value::Utf8("b".into()))],
                negated: false,
            },
        ),
    );
    assert_filter_equiv(&compound, &schema, &batch, &exec, true, "compound 3vl filter");

    // Cross-type coercion falls back cleanly (`expect_fast_path = false`) and still matches!
    let cross_type = Expr::binary(BinaryOp::Eq, fields[0].expression(), fields[2].expression());
    assert_filter_equiv(&cross_type, &schema, &batch, &exec, false, "i64 = f64 fallback");

    // Empty batch
    let empty_batch = make_batch(
        vec![
            arrow_col("i1", Arc::new(Int64Array::from(Vec::<Option<i64>>::new())), fields[0].data_type.clone()),
            arrow_col("i2", Arc::new(Int64Array::from(Vec::<Option<i64>>::new())), fields[1].data_type.clone()),
            arrow_col("f1", Arc::new(Float64Array::from(Vec::<Option<f64>>::new())), fields[2].data_type.clone()),
            arrow_col("f2", Arc::new(Float64Array::from(Vec::<Option<f64>>::new())), fields[3].data_type.clone()),
            arrow_col("b1", Arc::new(BooleanArray::from(Vec::<Option<bool>>::new())), fields[4].data_type.clone()),
            arrow_col("b2", Arc::new(BooleanArray::from(Vec::<Option<bool>>::new())), fields[5].data_type.clone()),
            arrow_col("s1", Arc::new(StringArray::from(Vec::<Option<&str>>::new())), fields[6].data_type.clone()),
            arrow_col("s2", Arc::new(StringArray::from(Vec::<Option<&str>>::new())), fields[7].data_type.clone()),
            arrow_col("bin1", Arc::new(BinaryArray::from(Vec::<Option<&[u8]>>::new())), fields[8].data_type.clone()),
            arrow_col("ts1", Arc::new(TimestampMicrosecondArray::from(Vec::<Option<i64>>::new()).with_timezone("UTC")), ts_ty),
            arrow_col("all_null", Arc::new(NullArray::new(0)), LogicalType::Null),
        ],
        0,
        mem,
    );
    assert_filter_equiv(&compound, &schema, &empty_batch, &exec, true, "empty batch compound");

    drop((batch, empty_batch));
    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

#[test]
fn vectorized_filter_randomized_differential_fuzz() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let fields = vec![
        plan_field(0, "a", LogicalType::Scalar(ScalarType::I64).maybe()),
        plan_field(1, "b", LogicalType::Scalar(ScalarType::F64).maybe()),
        plan_field(2, "c", LogicalType::Scalar(ScalarType::Bool).maybe()),
        plan_field(3, "d", LogicalType::Scalar(ScalarType::Utf8).maybe()),
    ];
    let schema = Schema::new(fields.clone()).unwrap();
    let mut rng = Rng::new(0xdead_beef_cafe_1234);

    let ops = [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq];
    let float_vals = [-0.0, 0.0, 1.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let str_vals = ["", "alpha", "beta", "gamma", "delta"];

    for trial in 0..40 {
        let len = match trial % 5 {
            0 => 0,
            1 => 1,
            2 => 63,
            3 => 64,
            _ => 137,
        };
        let a: Vec<Option<i64>> = (0..len).map(|_| if rng.range(4) == 0 { None } else { Some(rng.range(11) as i64 - 5) }).collect();
        let b: Vec<Option<f64>> = (0..len).map(|_| if rng.range(4) == 0 { None } else { Some(float_vals[rng.range(float_vals.len())]) }).collect();
        let c: Vec<Option<bool>> = (0..len).map(|_| match rng.range(3) { 0 => None, 1 => Some(false), _ => Some(true) }).collect();
        let d: Vec<Option<&str>> = (0..len).map(|_| if rng.range(4) == 0 { None } else { Some(str_vals[rng.range(str_vals.len())]) }).collect();
        let batch = make_batch(
            vec![
                arrow_col("a", Arc::new(Int64Array::from(a)), fields[0].data_type.clone()),
                arrow_col("b", Arc::new(Float64Array::from(b)), fields[1].data_type.clone()),
                arrow_col("c", Arc::new(BooleanArray::from(c)), fields[2].data_type.clone()),
                arrow_col("d", Arc::new(StringArray::from(d)), fields[3].data_type.clone()),
            ],
            len,
            mem,
        );

        let mk_atom = |rng: &mut Rng| -> Expr {
            match rng.range(7) {
                0 => Expr::binary(ops[rng.range(6)], fields[0].expression(), Expr::Literal(Value::I64(rng.range(11) as i64 - 5))),
                1 => Expr::binary(ops[rng.range(6)], fields[1].expression(), Expr::Literal(Value::F64(float_vals[rng.range(float_vals.len())]))),
                2 => fields[2].expression(),
                3 => Expr::binary(ops[rng.range(6)], fields[3].expression(), Expr::Literal(Value::Utf8(str_vals[rng.range(str_vals.len())].into()))),
                4 => Expr::unary(if rng.range(2) == 0 { UnaryOp::IsNull } else { UnaryOp::IsNotNull }, fields[rng.range(4)].expression()),
                5 => {
                    let n = rng.range(5);
                    let mut vals: Vec<Expr> = (0..n).map(|_| Expr::Literal(Value::I64(rng.range(11) as i64 - 5))).collect();
                    if rng.range(2) == 0 { vals.push(Expr::Literal(Value::Null)); }
                    Expr::In { expr: Box::new(fields[0].expression()), values: vals, negated: rng.range(2) == 0 }
                }
                _ => Expr::unary(UnaryOp::Not, fields[2].expression()),
            }
        };

        let p1 = mk_atom(&mut rng);
        let p2 = mk_atom(&mut rng);
        let p3 = mk_atom(&mut rng);
        let pred = Expr::binary(
            if rng.range(2) == 0 { BinaryOp::And } else { BinaryOp::Or },
            Expr::binary(if rng.range(2) == 0 { BinaryOp::And } else { BinaryOp::Or }, p1, p2),
            if rng.range(2) == 0 { Expr::unary(UnaryOp::Not, p3) } else { p3 },
        );
        assert_filter_equiv(&pred, &schema, &batch, &exec, true, &format!("fuzz trial {trial}"));
    }
}

// ============================================================================
// 2. Vectorized Aggregation & GROUP BY Differential Tests
// ============================================================================

#[tokio::test]
async fn vectorized_global_aggregates_match_reference_with_edge_cases() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;

    let f_i64 = plan_field(0, "vi", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_f64 = plan_field(1, "vf", LogicalType::Scalar(ScalarType::F64).maybe());
    let f_str = plan_field(2, "vs", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_null = plan_field(3, "vn", LogicalType::Scalar(ScalarType::I64).maybe());
    let input_schema = Schema::new(vec![f_i64.clone(), f_f64.clone(), f_str.clone(), f_null.clone()]).unwrap();
    let input_rel = Arc::new(Relation::new(input_schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());

    let aggs = vec![
        AggregateExpr { field: plan_field(10, "c_star", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(11, "c_i64", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::Count, argument: Some(f_i64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(12, "sum_i64", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Sum, argument: Some(f_i64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(13, "avg_i64", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Average, argument: Some(f_i64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(14, "min_i64", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Min, argument: Some(f_i64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(15, "max_i64", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Max, argument: Some(f_i64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(16, "sum_f64", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Sum, argument: Some(f_f64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(17, "avg_f64", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Average, argument: Some(f_f64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(18, "min_f64", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Min, argument: Some(f_f64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(19, "max_f64", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Max, argument: Some(f_f64.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(20, "min_str", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Min, argument: Some(f_str.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(21, "max_str", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Max, argument: Some(f_str.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(22, "sum_all_null", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Sum, argument: Some(f_null.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(23, "cnt_all_null", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::Count, argument: Some(f_null.expression()), distinct: false, filter: None, order_by: vec![] },
    ];
    let out_schema = Schema::new(aggs.iter().map(|a| a.field.clone()).collect()).unwrap();
    let rel = Arc::new(Relation::new(out_schema, RelationNode::Aggregate {
        input: input_rel,
        groups: vec![],
        aggregates: aggs.clone(),
    }).unwrap());
    let runtime = EmittedRelation::derive(rel, &[], mem).unwrap();

    // Multi-batch with a signed intermediate beyond i64 (i64::MAX + 10) that cancels exactly, -0.0 / +0.0, NaN, NULLs, all-NULL col.
    let b1 = make_batch(
        vec![
            arrow_col("vi", Arc::new(Int64Array::from(vec![Some(i64::MAX), None, Some(10)])), f_i64.data_type.clone()),
            arrow_col("vf", Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), None])), f_f64.data_type.clone()),
            arrow_col("vs", Arc::new(StringArray::from(vec![Some("zeta"), None, Some("alpha")])), f_str.data_type.clone()),
            arrow_col("vn", Arc::new(NullArray::new(3)), LogicalType::Null),
        ],
        3,
        mem,
    );
    let b2 = make_batch(
        vec![
            arrow_col("vi", Arc::new(Int64Array::from(vec![Some(-5), Some(i64::MIN)])), f_i64.data_type.clone()),
            arrow_col("vf", Arc::new(Float64Array::from(vec![Some(2.5), Some(f64::NAN)])), f_f64.data_type.clone()),
            arrow_col("vs", Arc::new(StringArray::from(vec![Some(""), Some("omega")])), f_str.data_type.clone()),
            arrow_col("vn", Arc::new(Int64Array::from(vec![None, None])), f_null.data_type.clone()),
        ],
        2,
        mem,
    );

    let cursor = AggregateCursor::from_batches(
        BatchInput::native(Box::new(VecBatches(VecDeque::from([b1, b2])))),
        input_schema,
        vec![],
        aggs,
        runtime,
        exec.clone(),
    )
    .unwrap();
    let out = drain_cursor(cursor).await.unwrap();
    let rows = collect_rows(&out);
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r[0], Value::I64(5)); // COUNT(*)
    assert_eq!(r[1], Value::I64(4)); // COUNT(vi)
    // The exact sum is 4, narrowed once; the average rounds that exact sum once.
    assert_eq!(r[2], Value::I64(4));
    assert_value_bit_eq(&r[3], &Value::F64(1.0), "avg_i64");
    assert_eq!(r[4], Value::I64(i64::MIN)); // MIN(vi)
    assert_eq!(r[5], Value::I64(i64::MAX)); // MAX(vi)
    assert!(matches!(r[6], Value::F64(v) if v.is_nan())); // SUM(vf) with NaN
    assert!(matches!(r[7], Value::F64(v) if v.is_nan())); // AVG(vf) with NaN
    assert_value_bit_eq(&r[8], &Value::F64(-0.0), "min_f64 preserves -0.0 < +0.0");
    assert!(matches!(r[9], Value::F64(v) if v.is_nan())); // MAX(vf) = NaN (> +inf)
    assert_eq!(r[10], Value::Utf8("".into())); // MIN(vs)
    assert_eq!(r[11], Value::Utf8("zeta".into())); // MAX(vs)
    assert_eq!(r[12], Value::Null); // SUM(all_null)
    assert_eq!(r[13], Value::I64(0)); // COUNT(all_null)

    drop((out, rows));
    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

#[tokio::test]
async fn vectorized_grouped_multi_key_and_filter_matches_reference_row_evaluator() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let ts_ty = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
    .maybe();

    let f_k1 = plan_field(0, "k1", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_k2 = plan_field(1, "k2", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_k3 = plan_field(2, "k3", LogicalType::Scalar(ScalarType::Bool).maybe());
    let f_k4 = plan_field(3, "k4", ts_ty.clone());
    let f_vi = plan_field(4, "vi", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_vf = plan_field(5, "vf", LogicalType::Scalar(ScalarType::F64).maybe());
    let f_vs = plan_field(6, "vs", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let input_schema = Schema::new(vec![
        f_k1.clone(), f_k2.clone(), f_k3.clone(), f_k4.clone(), f_vi.clone(), f_vf.clone(), f_vs.clone(),
    ])
    .unwrap();
    let input_rel = Arc::new(Relation::new(input_schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());

    let mut rng = Rng::new(0x1337_babe_9999);
    let total_rows = 450usize;
    let mut k1_all = Vec::with_capacity(total_rows);
    let mut k2_all = Vec::with_capacity(total_rows);
    let mut k3_all = Vec::with_capacity(total_rows);
    let mut k4_all = Vec::with_capacity(total_rows);
    let mut vi_all = Vec::with_capacity(total_rows);
    let mut vf_all = Vec::with_capacity(total_rows);
    let mut vs_all = Vec::with_capacity(total_rows);
    let str_keys = ["", "g0", "g1", "g2", "g3", "g4", "g5"];
    let float_vals = [-0.0, 0.0, 1.25, -3.5, 42.0, f64::NAN];

    for _ in 0..total_rows {
        k1_all.push(if rng.range(6) == 0 { None } else { Some((rng.range(12) as i64) - 2) });
        k2_all.push(if rng.range(6) == 0 { None } else { Some(str_keys[rng.range(str_keys.len())].to_owned()) });
        k3_all.push(match rng.range(3) { 0 => None, 1 => Some(false), _ => Some(true) });
        k4_all.push(if rng.range(5) == 0 { None } else { Some(1_000_000 * (rng.range(4) as i64)) });
        vi_all.push(if rng.range(5) == 0 { None } else { Some((rng.range(200) as i64) - 100) });
        vf_all.push(if rng.range(5) == 0 { None } else { Some(float_vals[rng.range(float_vals.len())]) });
        vs_all.push(if rng.range(5) == 0 { None } else { Some(format!("val_{}", rng.range(30))) });
    }

    // Split across uneven batches (sizes 0, 17, 64, 100, rest) to exercise multi-batch rehashing.
    let splits = [0, 0, 17, 81, 181, total_rows];
    let build_batches = || -> VecDeque<ColumnBatch> {
        let mut q = VecDeque::new();
        for w in splits.windows(2) {
            let (s, e) = (w[0], w[1]);
            let len = e - s;
            let b = make_batch(
                vec![
                    arrow_col("k1", Arc::new(Int64Array::from(k1_all[s..e].to_vec())), f_k1.data_type.clone()),
                    arrow_col("k2", Arc::new(StringArray::from(k2_all[s..e].iter().map(|v| v.as_deref()).collect::<Vec<_>>())), f_k2.data_type.clone()),
                    arrow_col("k3", Arc::new(BooleanArray::from(k3_all[s..e].to_vec())), f_k3.data_type.clone()),
                    arrow_col("k4", Arc::new(TimestampMicrosecondArray::from(k4_all[s..e].to_vec()).with_timezone("UTC")), ts_ty.clone()),
                    arrow_col("vi", Arc::new(Int64Array::from(vi_all[s..e].to_vec())), f_vi.data_type.clone()),
                    arrow_col("vf", Arc::new(Float64Array::from(vf_all[s..e].to_vec())), f_vf.data_type.clone()),
                    arrow_col("vs", Arc::new(StringArray::from(vs_all[s..e].iter().map(|v| v.as_deref()).collect::<Vec<_>>())), f_vs.data_type.clone()),
                ],
                len,
                mem,
            );
            q.push_back(b);
        }
        q
    };

    // Test single-key I64, single-key Utf8, single-key Bool, single-key Timestamp, and multi-key (I64, Utf8, Bool).
    let key_configs: Vec<Vec<usize>> = vec![vec![0], vec![1], vec![2], vec![3], vec![0, 1], vec![0, 2, 3]];

    for key_cols in key_configs {
        let groups: Vec<NamedExpr> = key_cols
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let src = &input_schema.fields()[c];
                NamedExpr { field: plan_field(100 + i as u32, &src.name, src.data_type.clone()), expr: src.expression() }
            })
            .collect();
        let filter_expr = Some(Expr::binary(BinaryOp::Gt, f_vi.expression(), Expr::Literal(Value::I64(-50))));
        let aggs = vec![
            AggregateExpr { field: plan_field(200, "c_star", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] },
            AggregateExpr { field: plan_field(201, "c_vi_f", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::Count, argument: Some(f_vi.expression()), distinct: false, filter: filter_expr.clone(), order_by: vec![] },
            AggregateExpr { field: plan_field(202, "sum_vi", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Sum, argument: Some(f_vi.expression()), distinct: false, filter: None, order_by: vec![] },
            AggregateExpr { field: plan_field(203, "avg_vi", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Average, argument: Some(f_vi.expression()), distinct: false, filter: filter_expr.clone(), order_by: vec![] },
            AggregateExpr { field: plan_field(204, "min_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Min, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
            AggregateExpr { field: plan_field(205, "max_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Max, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
            AggregateExpr { field: plan_field(206, "min_vs", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Min, argument: Some(f_vs.expression()), distinct: false, filter: None, order_by: vec![] },
            AggregateExpr { field: plan_field(207, "max_vs", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Max, argument: Some(f_vs.expression()), distinct: false, filter: None, order_by: vec![] },
        ];
        let mut out_fields: Vec<Field> = groups.iter().map(|g| g.field.clone()).collect();
        out_fields.extend(aggs.iter().map(|a| a.field.clone()));
        let rel = Arc::new(Relation::new(
            Schema::new(out_fields).unwrap(),
            RelationNode::Aggregate { input: Arc::clone(&input_rel), groups: groups.clone(), aggregates: aggs.clone() },
        ).unwrap());
        let runtime = EmittedRelation::derive(rel, &[], mem).unwrap();

        let cursor = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(build_batches()))),
            input_schema.clone(),
            groups,
            aggs,
            runtime,
            exec.clone(),
        )
        .unwrap();
        let actual_batches = drain_cursor(cursor).await.unwrap();
        let actual = collect_rows(&actual_batches);

        // Compute independent reference row-by-row in first-seen group order.
        #[derive(Default)]
        struct RefGroup {
            c_star: i64,
            c_vi_f: i64,
            sum_vi: Option<i64>,
            avg_sum: f64,
            avg_cnt: i64,
            min_vf: Option<f64>,
            max_vf: Option<f64>,
            min_vs: Option<String>,
            max_vs: Option<String>,
        }
        let mut key_order_list: Vec<Vec<Value>> = Vec::new();
        let mut ref_states: Vec<RefGroup> = Vec::new();

        for r in 0..total_rows {
            let key: Vec<Value> = key_cols
                .iter()
                .map(|&c| match c {
                    0 => k1_all[r].map_or(Value::Null, Value::I64),
                    1 => k2_all[r].clone().map_or(Value::Null, Value::Utf8),
                    2 => k3_all[r].map_or(Value::Null, Value::Bool),
                    3 => k4_all[r].map_or(Value::Null, |v| Value::instant(v, TimeUnit::Microsecond, "UTC")),
                    _ => unreachable!(),
                })
                .collect();
            let gid = match key_order_list.iter().position(|existing| existing == &key) {
                Some(id) => id,
                None => {
                    let id = ref_states.len();
                    key_order_list.push(key);
                    ref_states.push(RefGroup::default());
                    id
                }
            };
            let st = &mut ref_states[gid];
            st.c_star += 1;
            let pass_filter = vi_all[r].is_some_and(|v| v > -50);
            if let Some(v) = vi_all[r] {
                st.sum_vi = Some(st.sum_vi.map_or(v, |s| s + v));
                if pass_filter {
                    st.c_vi_f += 1;
                    if st.avg_cnt == 0 { st.avg_sum = v as f64; } else { st.avg_sum += v as f64; }
                    st.avg_cnt += 1;
                }
            }
            if let Some(v) = vf_all[r] {
                if st.min_vf.is_none_or(|p| f64_key(v) < f64_key(p)) { st.min_vf = Some(v); }
                if st.max_vf.is_none_or(|p| f64_key(v) > f64_key(p)) { st.max_vf = Some(v); }
            }
            if let Some(s) = &vs_all[r] {
                if st.min_vs.as_ref().is_none_or(|p| s.as_bytes() < p.as_bytes()) { st.min_vs = Some(s.clone()); }
                if st.max_vs.as_ref().is_none_or(|p| s.as_bytes() > p.as_bytes()) { st.max_vs = Some(s.clone()); }
            }
        }

        let expected: Vec<Vec<Value>> = key_order_list
            .into_iter()
            .zip(ref_states)
            .map(|(mut key, st)| {
                key.push(Value::I64(st.c_star));
                key.push(Value::I64(st.c_vi_f));
                key.push(st.sum_vi.map_or(Value::Null, Value::I64));
                key.push(if st.avg_cnt == 0 { Value::Null } else { Value::F64(st.avg_sum / st.avg_cnt as f64) });
                key.push(st.min_vf.map_or(Value::Null, Value::F64));
                key.push(st.max_vf.map_or(Value::Null, Value::F64));
                key.push(st.min_vs.map_or(Value::Null, Value::Utf8));
                key.push(st.max_vs.map_or(Value::Null, Value::Utf8));
                key
            })
            .collect();

        assert_rows_bit_eq(&actual, &expected, &format!("GROUP BY cols={key_cols:?}"));
    }

    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

#[tokio::test]
async fn vectorized_grouped_demotes_cleanly_on_midstream_selected_batch() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let f_k = plan_field(0, "k", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_v = plan_field(1, "v", LogicalType::Scalar(ScalarType::I64).maybe());
    let schema = Schema::new(vec![f_k.clone(), f_v.clone()]).unwrap();
    let input_rel = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let groups = vec![NamedExpr { field: plan_field(10, "k", f_k.data_type.clone()), expr: f_k.expression() }];
    let aggs = vec![AggregateExpr {
        field: plan_field(11, "s", f_v.data_type.clone()),
        function: AggregateFunction::Sum,
        argument: Some(f_v.expression()),
        distinct: false,
        filter: None,
        order_by: vec![],
    }];
    let rel = Arc::new(Relation::new(
        Schema::new(vec![groups[0].field.clone(), aggs[0].field.clone()]).unwrap(),
        RelationNode::Aggregate { input: input_rel, groups: groups.clone(), aggregates: aggs.clone() },
    ).unwrap());
    let runtime = EmittedRelation::derive(rel, &[], mem).unwrap();

    // Batch 1: flat Arrow (uses GroupTable + VectorizedAccumulator).
    let b1 = make_batch(
        vec![
            arrow_col("k", Arc::new(Int64Array::from(vec![Some(1), Some(2), None])), f_k.data_type.clone()),
            arrow_col("v", Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(30)])), f_v.data_type.clone()),
        ],
        3,
        mem,
    );
    let k_src: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), Some(3), None]));
    let v_src: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), Some(99), Some(7), Some(11)]));
    let mut k_field = Arc::new(rtdb_columnar::to_field("k", &f_k.data_type).unwrap());
    Arc::make_mut(&mut k_field).metadata_mut().insert("test", "group");
    let v_field = Arc::new(rtdb_columnar::to_field("v", &f_v.data_type).unwrap());
    let sel_k = Column::Selected(SelectedColumn::new(
        vec![Some((k_src, k_field, Some(f_k.data_type.clone()), None))],
        Arc::new(vec![(0, 0), (0, 1), (0, 2)]),
    ));
    let sel_v = Column::Selected(SelectedColumn::new(
        vec![Some((v_src, v_field, Some(f_v.data_type.clone()), None))],
        Arc::new(vec![(0, 0), (0, 2), (0, 3)]),
    ));
    let b2 = make_batch(vec![sel_k, sel_v], 3, mem);

    let cursor = AggregateCursor::from_batches(
        BatchInput::native(Box::new(VecBatches(VecDeque::from([b1, b2])))),
        schema,
        groups,
        aggs,
        runtime,
        exec.clone(),
    )
    .unwrap();
    let out = drain_cursor(cursor).await.unwrap();
    let rows = collect_rows(&out);
    assert_eq!(
        rows,
        vec![
            vec![Value::I64(1), Value::I64(10)],
            vec![Value::I64(2), Value::I64(25)],
            vec![Value::Null, Value::I64(41)],
            vec![Value::I64(3), Value::I64(7)],
        ]
    );
}

#[tokio::test]
async fn an_integer_average_rounds_once_on_the_flat_the_row_and_the_demoted_path() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let f_k = plan_field(0, "k", LogicalType::Scalar(ScalarType::I64));
    let f_v = plan_field(1, "v", LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![f_k.clone(), f_v.clone()]).unwrap();
    let input_rel = Arc::new(Relation::new(schema.clone(), RelationNode::Values { rows: vec![] }).unwrap());
    let key = NamedExpr { field: plan_field(10, "k", f_k.data_type.clone()), expr: f_k.expression() };
    let average = AggregateExpr {
        field: plan_field(11, "a", LogicalType::Scalar(ScalarType::F64).maybe()),
        function: AggregateFunction::Average,
        argument: Some(f_v.expression()),
        distinct: false,
        filter: None,
        order_by: vec![],
    };
    let flat = |values: &[i64]| make_batch(
        vec![
            arrow_col("k", Arc::new(Int64Array::from(vec![1; values.len()])), f_k.data_type.clone()),
            arrow_col("v", Arc::new(Int64Array::from(values.to_vec())), f_v.data_type.clone()),
        ],
        values.len(),
        mem,
    );
    let selected = |values: &[i64]| {
        let positions = Arc::new((0..values.len()).rev().map(|row| (0, row)).collect::<Vec<_>>());
        let column = |field: &Field, array: ArrayRef| {
            let arrow = Arc::new(rtdb_columnar::to_field(&field.name, &field.data_type).unwrap());
            Column::Selected(SelectedColumn::new(
                vec![Some((array, arrow, Some(field.data_type.clone()), None))],
                Arc::clone(&positions),
            ))
        };
        make_batch(
            vec![
                column(&f_k, Arc::new(Int64Array::from(vec![1; values.len()]))),
                column(&f_v, Arc::new(Int64Array::from_iter_values(values.iter().rev().copied()))),
            ],
            values.len(),
            mem,
        )
    };

    // The exact mean is 2^53 + 1, a tie that rounds to 2^53. Rounding the sum first gives 2^53 + 2.
    let whole = 1_i64 << 53;
    let values = [whole, whole, whole + 3];
    let layouts: [&dyn Fn() -> Vec<ColumnBatch>; 3] = [
        &|| vec![flat(&values)],
        &|| vec![selected(&values)],
        &|| vec![flat(&values[..1]), selected(&values[1..])],
    ];
    for batches in layouts {
        for groups in [vec![], vec![key.clone()]] {
            let mut out: Vec<Field> = groups.iter().map(|group| group.field.clone()).collect();
            out.push(average.field.clone());
            let rel = Arc::new(Relation::new(
                Schema::new(out).unwrap(),
                RelationNode::Aggregate {
                    input: Arc::clone(&input_rel),
                    groups: groups.clone(),
                    aggregates: vec![average.clone()],
                },
            ).unwrap());
            let cursor = AggregateCursor::from_batches(
                BatchInput::native(Box::new(VecBatches(batches().into()))),
                schema.clone(),
                groups,
                vec![average.clone()],
                EmittedRelation::derive(rel, &[], mem).unwrap(),
                exec.clone(),
            )
            .unwrap();
            let rows = collect_rows(&drain_cursor(cursor).await.unwrap());
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].last(), Some(&Value::F64(whole as f64)));
        }
    }
}

// ============================================================================
// 3. Vectorized Bounded Top-K Differential Tests
// ============================================================================

#[tokio::test]
async fn vectorized_top_k_matches_full_stable_sort_across_types_ties_nulls_and_offsets() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let ts_ty = LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    })
    .maybe();

    let f_i = plan_field(0, "ki", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_f = plan_field(1, "kf", LogicalType::Scalar(ScalarType::F64).maybe());
    let f_s = plan_field(2, "ks", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_t = plan_field(3, "kt", ts_ty.clone());
    let f_id = plan_field(4, "seq", LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![f_i.clone(), f_f.clone(), f_s.clone(), f_t.clone(), f_id.clone()]).unwrap();

    let mut rng = Rng::new(0xfeed_face_4242);
    let total_rows = 320usize;
    let float_pool = [f64::NEG_INFINITY, -2.5, -0.0, 0.0, 2.5, f64::INFINITY, f64::NAN];
    // Include long shared >8-byte prefixes to exercise byte-prefix tie-breaking!
    let str_pool = [
        "",
        "same_8bp_aaa",
        "same_8bp_aab",
        "same_8bp_aac",
        "same_8bp_a",
        "zzz",
    ];
    let mut ki = Vec::with_capacity(total_rows);
    let mut kf = Vec::with_capacity(total_rows);
    let mut ks = Vec::with_capacity(total_rows);
    let mut kt = Vec::with_capacity(total_rows);
    let mut seq = Vec::with_capacity(total_rows);
    for r in 0..total_rows {
        ki.push(if rng.range(6) == 0 { None } else { Some((rng.range(15) as i64) - 7) });
        kf.push(if rng.range(6) == 0 { None } else { Some(float_pool[rng.range(float_pool.len())]) });
        ks.push(if rng.range(6) == 0 { None } else { Some(str_pool[rng.range(str_pool.len())].to_owned()) });
        kt.push(if rng.range(6) == 0 { None } else { Some(1_000_000 * (rng.range(20) as i64)) });
        seq.push(r as i64);
    }

    let make_input = |sizes: &[usize]| -> VecDeque<ColumnBatch> {
        let mut q = VecDeque::new();
        let mut pos = 0;
        for &sz in sizes {
            let end = (pos + sz).min(total_rows);
            let len = end - pos;
            q.push_back(make_batch(
                vec![
                    arrow_col("ki", Arc::new(Int64Array::from(ki[pos..end].to_vec())), f_i.data_type.clone()),
                    arrow_col("kf", Arc::new(Float64Array::from(kf[pos..end].to_vec())), f_f.data_type.clone()),
                    arrow_col("ks", Arc::new(StringArray::from(ks[pos..end].iter().map(|s| s.as_deref()).collect::<Vec<_>>())), f_s.data_type.clone()),
                    arrow_col("kt", Arc::new(TimestampMicrosecondArray::from(kt[pos..end].to_vec()).with_timezone("UTC")), ts_ty.clone()),
                    arrow_col("seq", Arc::new(Int64Array::from(seq[pos..end].to_vec())), f_id.data_type.clone()),
                ],
                len,
                mem,
            ));
            pos = end;
        }
        q
    };

    let full_rows: Vec<Vec<Value>> = (0..total_rows)
        .map(|r| {
            vec![
                ki[r].map_or(Value::Null, Value::I64),
                kf[r].map_or(Value::Null, Value::F64),
                ks[r].clone().map_or(Value::Null, Value::Utf8),
                kt[r].map_or(Value::Null, |v| Value::instant(v, TimeUnit::Microsecond, "UTC")),
                Value::I64(seq[r]),
            ]
        })
        .collect();

    let order_specs: Vec<Vec<(usize, bool, bool)>> = vec![
        vec![(0, false, false)],
        vec![(0, true, true)],
        vec![(1, false, false)],
        vec![(1, true, false)],
        vec![(2, false, true)],
        vec![(2, true, false)],
        vec![(3, false, false)],
        vec![(1, false, false), (2, true, true)],
        vec![(0, true, false), (2, false, false), (3, true, true)],
    ];

    for spec in order_specs {
        let order: Vec<SortExpr> = spec
            .iter()
            .map(|&(col, desc, nf)| SortExpr {
                expr: schema.fields()[col].expression(),
                descending: desc,
                nulls_first: nf,
            })
            .collect();

        // Compute full stable reference sort using exact `OrderKey`.
        let mut indices: Vec<usize> = (0..total_rows).collect();
        let zone = ZoneId::utc();
        indices.sort_by(|&a, &b| {
            for &(col, desc, nf) in &spec {
                let dir = Direction::new(desc, nf);
                let ka = OrderKey::from_value(&full_rows[a][col], zone).unwrap();
                let kb = OrderKey::from_value(&full_rows[b][col], zone).unwrap();
                let ord = dir.compare_key(&ka, &kb);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            a.cmp(&b)
        });

        for (offset, fetch) in [(0u64, 10u64), (5, 15), (25, 25), (315, 20), (400, 10), (0, u64::MAX)] {
            let limit = offset + fetch;
            let start = (offset as usize).min(total_rows);
            let end = (limit as usize).min(total_rows);
            let expected: Vec<Vec<Value>> = indices[start..end].iter().map(|&i| full_rows[i].clone()).collect();

            for sizes in [&[total_rows][..], &[11, 0, 37, 64, 53, 80, 75][..]] {
                let sort = BatchSort::new(
                    BatchInput::native(Box::new(VecBatches(make_input(sizes)))),
                    schema.clone(),
                    order.clone(),
                    Arc::new(exec.clone()),
                    offset,
                    limit,
                )
                .unwrap();
                let actual_batches = drain_cursor(sort).await.unwrap();
                let actual = collect_rows(&actual_batches);

                assert_rows_bit_eq(
                    &actual,
                    &expected,
                    &format!("TopK spec={spec:?} offset={offset} fetch={fetch}"),
                );
            }
        }
    }

    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

#[tokio::test]
async fn top_k_recycles_evicted_sources_across_single_row_batches() {
    struct Descending {
        remaining: i64,
        memory: Arc<MemoryBudget>,
    }

    #[async_trait]
    impl BatchCursor for Descending {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            if self.remaining == 0 {
                return Ok(None);
            }
            self.remaining -= 1;
            let key = arrow_col("k", Arc::new(Int64Array::from(vec![self.remaining])), LogicalType::Scalar(ScalarType::I64));
            Ok(Some(make_batch(vec![key], 1, &self.memory)))
        }
    }

    let exec = TestExecution::new(TestOptions::default(), 256 * 1024);
    let memory = Arc::clone(&exec.context.memory);
    let key = plan_field(0, "k", LogicalType::Scalar(ScalarType::I64));
    let order = vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }];
    let input = Descending { remaining: 8192, memory: Arc::clone(&memory) };
    let sort = BatchSort::new(
        BatchInput::native(Box::new(input)), Schema::new(vec![key]).unwrap(), order, Arc::new(exec), 0, 1,
    ).unwrap();
    let rows = collect_rows(&drain_cursor(sort).await.unwrap());
    assert_rows_bit_eq(&rows, &[vec![Value::I64(0)]], "last batch wins");
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn vectorized_top_k_compacts_large_unused_payloads_to_bounded_memory() {
    // Tight sort_memory_bytes forces compaction across many batches with large payloads.
    let exec = TestExecution::new(
        TestOptions { batch_rows: 16, sort_memory_bytes: 128 * 1024 },
        4 << 20,
    );
    let mem = &exec.context.memory;
    let f_k = plan_field(0, "k", LogicalType::Scalar(ScalarType::I64));
    let f_p = plan_field(1, "p", LogicalType::Scalar(ScalarType::Utf8));
    let schema = Schema::new(vec![f_k.clone(), f_p.clone()]).unwrap();
    let order = vec![SortExpr { expr: f_k.expression(), descending: false, nulls_first: false }];

    let mut q = VecDeque::new();
    for b in 0..20i64 {
        let keys: Vec<i64> = (0..16).map(|i| (20 - b) * 100 + i).collect();
        let payloads: Vec<String> = (0..16).map(|_| "x".repeat(4096)).collect();
        q.push_back(make_batch(
            vec![
                arrow_col("k", Arc::new(Int64Array::from(keys)), f_k.data_type.clone()),
                arrow_col("p", Arc::new(StringArray::from(payloads)), f_p.data_type.clone()),
            ],
            16,
            mem,
        ));
    }

    let sort = BatchSort::new(
        BatchInput::native(Box::new(VecBatches(q))),
        schema,
        order,
        Arc::new(exec.clone()),
        2,
        7,
    )
    .unwrap();
    let out = drain_cursor(sort).await.unwrap();
    let rows = collect_rows(&out);
    let got_keys: Vec<i64> = rows
        .iter()
        .map(|r| match r[0] { Value::I64(v) => v, _ => panic!("expected i64") })
        .collect();
    assert_eq!(got_keys, vec![102, 103, 104, 105, 106]);

    drop((out, rows));
    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

// ============================================================================
// 4. Vectorized Primitive Hash-Join Differential Tests
// ============================================================================

struct TestJoinWork {
    memory: Arc<MemoryBudget>,
    spill: Arc<SpillRegion>,
    build_rows_limit: i64,
}

impl BatchWork for TestJoinWork {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> { Ok(()) }
}

impl KeyWork for TestJoinWork {
    fn timezone(&self) -> &str { "UTC" }
}

impl JoinProbe for TestJoinWork {
    fn table_rows(&self, _table: &rtdb_plan::QualifiedTable) -> Option<u64> { None }
    fn table_iids(&self, _table: &rtdb_plan::QualifiedTable) -> Option<TableIids> { None }
    fn page_seed(&self, _: Option<&rtdb_plan::QualifiedTable>) -> Option<StatsSeed> { None }
}

#[async_trait]
impl JoinWork for TestJoinWork {
    fn join_build_rows(&self) -> i64 { self.build_rows_limit }
    async fn create_spill(&self) -> Result<SpillWriter> {
        self.spill.create(&self.memory).await
    }
    async fn spill_reader(&self, file: &Arc<SpillFile>) -> Result<SpillReader> {
        file.reader(Arc::clone(&self.memory), [CancellationToken::new(), CancellationToken::new()]).await
    }
}

fn reference_join(
    build_rows: &[Vec<Value>],
    probe_rows: &[Vec<Value>],
    kind: JoinKind,
    swapped: bool,
) -> Vec<Vec<Value>> {
    let build_left = !swapped;
    let preserves_probe = matches!(kind, JoinKind::Full | JoinKind::Single)
        || (kind == JoinKind::Left && !build_left)
        || (kind == JoinKind::Right && build_left);
    let tracks_build = kind == JoinKind::Full
        || (kind == JoinKind::Left && build_left)
        || (kind == JoinKind::Right && !build_left);

    let keys_eq = |a: &Value, b: &Value| -> bool {
        let an = matches!(a, Value::Null | Value::Undefined);
        let bn = matches!(b, Value::Null | Value::Undefined);
        !an && !bn && a == b
    };

    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        let want = kind == JoinKind::Semi;
        return probe_rows
            .iter()
            .filter(|pr| {
                let matched = build_rows.iter().any(|br| keys_eq(&br[0], &pr[0]));
                matched == want
            })
            .cloned()
            .collect();
    }

    let b_width = build_rows.first().map_or(2, Vec::len);
    let p_width = probe_rows.first().map_or(2, Vec::len);
    let mut unmatched = vec![true; build_rows.len()];
    let mut out = Vec::new();

    for pr in probe_rows {
        let mut matched = false;
        for (bi, br) in build_rows.iter().enumerate() {
            if keys_eq(&br[0], &pr[0]) {
                matched = true;
                unmatched[bi] = false;
                let mut row = Vec::with_capacity(b_width + p_width);
                if swapped {
                    row.extend(pr.iter().cloned());
                    row.extend(br.iter().cloned());
                } else {
                    row.extend(br.iter().cloned());
                    row.extend(pr.iter().cloned());
                }
                out.push(row);
            }
        }
        if !matched && preserves_probe {
            let mut row = Vec::with_capacity(b_width + p_width);
            if swapped {
                row.extend(pr.iter().cloned());
                row.extend(std::iter::repeat_n(Value::Null, b_width));
            } else {
                row.extend(std::iter::repeat_n(Value::Null, b_width));
                row.extend(pr.iter().cloned());
            }
            out.push(row);
        }
    }

    if tracks_build {
        for (bi, br) in build_rows.iter().enumerate() {
            if unmatched[bi] {
                let mut row = Vec::with_capacity(b_width + p_width);
                if swapped {
                    row.extend(std::iter::repeat_n(Value::Null, p_width));
                    row.extend(br.iter().cloned());
                } else {
                    row.extend(br.iter().cloned());
                    row.extend(std::iter::repeat_n(Value::Null, p_width));
                }
                out.push(row);
            }
        }
    }
    out
}

async fn run_primitive_join_case(
    key_ty: LogicalType,
    build_batches: Vec<ColumnBatch>,
    probe_batches: Vec<ColumnBatch>,
    kind: JoinKind,
    swapped: bool,
    count_only: bool,
    exec: &TestExecution,
) -> Result<Vec<ColumnBatch>> {
    let mem = &exec.context.memory;
    let b_key = plan_field(0, "bk", key_ty.clone());
    let b_val = plan_field(1, "bv", LogicalType::Scalar(ScalarType::I64));
    let p_key = plan_field(2, "pk", key_ty);
    let p_val = plan_field(3, "pv", LogicalType::Scalar(ScalarType::I64));

    let b_schema = Schema::new(vec![b_key.clone(), b_val]).unwrap();
    let p_schema = Schema::new(vec![p_key.clone(), p_val]).unwrap();
    let b_rel = Arc::new(Relation::new(b_schema, RelationNode::Values { rows: vec![] }).unwrap());
    let p_rel = Arc::new(Relation::new(p_schema, RelationNode::Values { rows: vec![] }).unwrap());
    let cond = Expr::binary(BinaryOp::Eq, b_key.expression(), p_key.expression());
    let layout = JoinLayout::new(&b_rel, &p_rel, Some(&cond), mem).unwrap();
    let order = key_order(&layout).unwrap();
    let probe_runtime = EmittedRelation::derive(p_rel, &[], mem).unwrap();

    let probe_input = ProbeInput::new(probe_runtime, super::BatchShape::Native, None, move |_| {
        Box::pin(async move {
            Ok(Some(Box::new(VecBatches(VecDeque::from(probe_batches))) as rtdb_columnar::BoxBatchCursor))
        })
    });
    let work = Arc::new(TestJoinWork {
        memory: Arc::clone(mem),
        spill: Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX).unwrap()),
        build_rows_limit: 100_000,
    });
    let mut join = BatchJoin::new(
        BatchInput::native(Box::new(VecBatches(VecDeque::from(build_batches)))),
        probe_input,
        layout,
        order,
        exec.expressions.clone(),
        work,
    )
    .with_kind(kind);
    if swapped {
        join = join.build_right();
    }
    if count_only {
        join = join.counting_rows();
    }
    drain_cursor(join).await
}

#[tokio::test]
async fn vectorized_primitive_hash_join_matches_reference_across_types_and_kinds() {
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;

    // 1. Int64 keys with duplicates, NULLs, unmatched build & probe, across all join kinds!
    let i64_ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let build_k: Vec<Option<i64>> = vec![Some(10), None, Some(20), Some(10), Some(30), None, Some(20)];
    let build_v: Vec<i64> = (0..build_k.len() as i64).collect();
    let probe_k: Vec<Option<i64>> = vec![Some(20), None, Some(99), Some(10), Some(20)];
    let probe_v: Vec<i64> = (100..100 + probe_k.len() as i64).collect();

    let build_ref: Vec<Vec<Value>> = build_k.iter().zip(&build_v).map(|(k, &v)| vec![k.map_or(Value::Null, Value::I64), Value::I64(v)]).collect();
    let probe_ref: Vec<Vec<Value>> = probe_k.iter().zip(&probe_v).map(|(k, &v)| vec![k.map_or(Value::Null, Value::I64), Value::I64(v)]).collect();

    let mk_i64_build = || {
        vec![
            make_batch(vec![
                arrow_col("bk", Arc::new(Int64Array::from(build_k[..3].to_vec())), i64_ty.clone()),
                arrow_col("bv", Arc::new(Int64Array::from(build_v[..3].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], 3, mem),
            make_batch(vec![
                arrow_col("bk", Arc::new(Int64Array::from(build_k[3..].to_vec())), i64_ty.clone()),
                arrow_col("bv", Arc::new(Int64Array::from(build_v[3..].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], build_k.len() - 3, mem),
        ]
    };
    let mk_i64_probe = || {
        vec![
            make_batch(vec![
                arrow_col("pk", Arc::new(Int64Array::from(probe_k[..2].to_vec())), i64_ty.clone()),
                arrow_col("pv", Arc::new(Int64Array::from(probe_v[..2].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], 2, mem),
            make_batch(vec![
                arrow_col("pk", Arc::new(Int64Array::from(probe_k[2..].to_vec())), i64_ty.clone()),
                arrow_col("pv", Arc::new(Int64Array::from(probe_v[2..].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], probe_k.len() - 2, mem),
        ]
    };

    for (kind, swapped) in [
        (JoinKind::Inner, false),
        (JoinKind::Inner, true),
        (JoinKind::Left, false),
        (JoinKind::Left, true),
        (JoinKind::Right, false),
        (JoinKind::Right, true),
        (JoinKind::Full, false),
        (JoinKind::Full, true),
        (JoinKind::Semi, false),
        (JoinKind::Anti, false),
    ] {
        let out = run_primitive_join_case(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), kind, swapped, false, &exec)
            .await
            .unwrap();
        let actual = collect_rows(&out);
        let expected = reference_join(&build_ref, &probe_ref, kind, swapped);
        assert_rows_bit_eq(&actual, &expected, &format!("I64 join kind={kind:?} swapped={swapped}"));

        let one_batch = |keys: &[Option<i64>], values: &[i64]| {
            vec![make_batch(vec![
                arrow_col("key", Arc::new(Int64Array::from(keys.to_vec())), i64_ty.clone()),
                arrow_col("value", Arc::new(Int64Array::from(values.to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], keys.len(), mem)]
        };
        let single = run_primitive_join_case(
            i64_ty.clone(), one_batch(&build_k, &build_v), one_batch(&probe_k, &probe_v),
            kind, swapped, false, &exec,
        ).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&single), &expected, "single-batch nullable I64 join");
    }

    // Inner count_only fast path
    let count_out = run_primitive_join_case(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), JoinKind::Inner, false, true, &exec)
        .await
        .unwrap();
    let count_rows: usize = count_out.iter().map(|b| b.len).sum();
    let expected_inner = reference_join(&build_ref, &probe_ref, JoinKind::Inner, false).len();
    assert_eq!(count_rows, expected_inner, "Inner count_only row count mismatch");

    // Single join cardinality violation error on duplicate key
    let single_err = run_primitive_join_case(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), JoinKind::Single, false, false, &exec)
        .await;
    assert!(single_err.is_err(), "Single join must fail on duplicate key match");

    // 2. Utf8, Binary, and Zoned Timestamp primitive equi-joins across Inner, Left, Semi, Anti!
    let utf8_ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let bk_s = vec![Some("alpha"), None, Some("beta"), Some("alpha"), Some("")];
    let pk_s = vec![Some("beta"), Some("missing"), None, Some("alpha"), Some("")];
    let b_ref_s: Vec<Vec<Value>> = bk_s.iter().enumerate().map(|(i, k)| vec![k.map_or(Value::Null, |s| Value::Utf8(s.into())), Value::I64(i as i64)]).collect();
    let p_ref_s: Vec<Vec<Value>> = pk_s.iter().enumerate().map(|(i, k)| vec![k.map_or(Value::Null, |s| Value::Utf8(s.into())), Value::I64(10 + i as i64)]).collect();
    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Full, JoinKind::Semi, JoinKind::Anti] {
        let bb = vec![make_batch(vec![
            arrow_col("bk", Arc::new(StringArray::from(bk_s.clone())), utf8_ty.clone()),
            arrow_col("bv", Arc::new(Int64Array::from((0..bk_s.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], bk_s.len(), mem)];
        let pb = vec![make_batch(vec![
            arrow_col("pk", Arc::new(StringArray::from(pk_s.clone())), utf8_ty.clone()),
            arrow_col("pv", Arc::new(Int64Array::from((10..10 + pk_s.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], pk_s.len(), mem)];
        let out = run_primitive_join_case(utf8_ty.clone(), bb, pb, kind, false, false, &exec).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&out), &reference_join(&b_ref_s, &p_ref_s, kind, false), &format!("Utf8 join {kind:?}"));
    }

    let bin_ty = LogicalType::Scalar(ScalarType::Binary).maybe();
    let bk_b: Vec<Option<&[u8]>> = vec![Some(b"\x01\x02"), None, Some(b"\xff"), Some(b"\x01\x02")];
    let pk_b: Vec<Option<&[u8]>> = vec![Some(b"\x01\x02"), Some(b"\x00"), None];
    let b_ref_b: Vec<Vec<Value>> = bk_b.iter().enumerate().map(|(i, k)| vec![k.map_or(Value::Null, |s| Value::Binary(s.to_vec())), Value::I64(i as i64)]).collect();
    let p_ref_b: Vec<Vec<Value>> = pk_b.iter().enumerate().map(|(i, k)| vec![k.map_or(Value::Null, |s| Value::Binary(s.to_vec())), Value::I64(10 + i as i64)]).collect();
    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Semi, JoinKind::Anti] {
        let bb = vec![make_batch(vec![
            arrow_col("bk", Arc::new(BinaryArray::from(bk_b.clone())), bin_ty.clone()),
            arrow_col("bv", Arc::new(Int64Array::from((0..bk_b.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], bk_b.len(), mem)];
        let pb = vec![make_batch(vec![
            arrow_col("pk", Arc::new(BinaryArray::from(pk_b.clone())), bin_ty.clone()),
            arrow_col("pv", Arc::new(Int64Array::from((10..10 + pk_b.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], pk_b.len(), mem)];
        let out = run_primitive_join_case(bin_ty.clone(), bb, pb, kind, false, false, &exec).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&out), &reference_join(&b_ref_b, &p_ref_b, kind, false), &format!("Binary join {kind:?}"));
    }

    let ts_ty = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }).maybe();
    let bk_t = vec![Some(1000i64), None, Some(2000), Some(1000)];
    let pk_t = vec![Some(1000i64), Some(3000), None];
    let b_ref_t: Vec<Vec<Value>> = bk_t.iter().enumerate().map(|(i, k)| vec![
        k.map_or(Value::Null, |v| Value::instant(v, TimeUnit::Microsecond, "UTC")),
        Value::I64(i as i64),
    ]).collect();
    let p_ref_t: Vec<Vec<Value>> = pk_t.iter().enumerate().map(|(i, k)| vec![
        k.map_or(Value::Null, |v| Value::instant(v, TimeUnit::Microsecond, "UTC")),
        Value::I64(10 + i as i64),
    ]).collect();
    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Semi, JoinKind::Anti] {
        let bb = vec![make_batch(vec![
            arrow_col("bk", Arc::new(TimestampMicrosecondArray::from(bk_t.clone()).with_timezone("UTC")), ts_ty.clone()),
            arrow_col("bv", Arc::new(Int64Array::from((0..bk_t.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], bk_t.len(), mem)];
        let pb = vec![make_batch(vec![
            arrow_col("pk", Arc::new(TimestampMicrosecondArray::from(pk_t.clone()).with_timezone("UTC")), ts_ty.clone()),
            arrow_col("pv", Arc::new(Int64Array::from((10..10 + pk_t.len() as i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
        ], pk_t.len(), mem)];
        let out = run_primitive_join_case(ts_ty.clone(), bb, pb, kind, false, false, &exec).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&out), &reference_join(&b_ref_t, &p_ref_t, kind, false), &format!("Timestamp join {kind:?}"));
    }

    let all_null_probe = vec![make_batch(vec![
        arrow_col("pk", Arc::new(NullArray::new(3)), LogicalType::Null),
        arrow_col("pv", Arc::new(Int64Array::from(vec![100, 101, 102])), LogicalType::Scalar(ScalarType::I64)),
    ], 3, mem)];
    let all_null_ref: Vec<Vec<Value>> = (100..103).map(|v| vec![Value::Null, Value::I64(v)]).collect();
    let out_anti_null = run_primitive_join_case(i64_ty.clone(), mk_i64_build(), all_null_probe, JoinKind::Anti, false, false, &exec)
        .await
        .unwrap();
    assert_rows_bit_eq(&collect_rows(&out_anti_null), &reference_join(&build_ref, &all_null_ref, JoinKind::Anti, false), "Anti all-NULL probe");

    let sel_src: ArrayRef = Arc::new(Int64Array::from(probe_k.clone()));
    let sel_field = Arc::new(rtdb_columnar::to_field("pk", &i64_ty).unwrap());
    let sel_col = Column::Selected(SelectedColumn::new(
        vec![Some((sel_src, sel_field, Some(i64_ty.clone()), None))],
        Arc::new((0..probe_k.len()).map(|r| (0, r)).collect()),
    ));
    let sel_probe = vec![make_batch(vec![
        sel_col,
        arrow_col("pv", Arc::new(Int64Array::from(probe_v.clone())), LogicalType::Scalar(ScalarType::I64)),
    ], probe_k.len(), mem)];
    let out_sel = run_primitive_join_case(i64_ty.clone(), mk_i64_build(), sel_probe, JoinKind::Inner, false, false, &exec)
        .await
        .unwrap();
    assert_rows_bit_eq(&collect_rows(&out_sel), &reference_join(&build_ref, &probe_ref, JoinKind::Inner, false), "SelectedColumn probe");

    drop((count_out, out_anti_null, out_sel));
    let mem_budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(mem_budget.used_bytes(), 0);
}

// ============================================================================
// 5. Morsel-Driven Intra-Query Parallelism Equivalence & Safety Tests
// ============================================================================

async fn run_primitive_join_with_config(
    key_ty: LogicalType,
    build_batches: Vec<ColumnBatch>,
    probe_batches: Vec<ColumnBatch>,
    kind: JoinKind,
    swapped: bool,
    count_only: bool,
    exec: &TestExecution,
    config: MorselConfig,
) -> Result<Vec<ColumnBatch>> {
    let mem = &exec.context.memory;
    let b_key = plan_field(0, "bk", key_ty.clone());
    let b_val = plan_field(1, "bv", LogicalType::Scalar(ScalarType::I64));
    let p_key = plan_field(2, "pk", key_ty);
    let p_val = plan_field(3, "pv", LogicalType::Scalar(ScalarType::I64));

    let b_schema = Schema::new(vec![b_key.clone(), b_val]).unwrap();
    let p_schema = Schema::new(vec![p_key.clone(), p_val]).unwrap();
    let b_rel = Arc::new(Relation::new(b_schema, RelationNode::Values { rows: vec![] }).unwrap());
    let p_rel = Arc::new(Relation::new(p_schema, RelationNode::Values { rows: vec![] }).unwrap());
    let cond = Expr::binary(BinaryOp::Eq, b_key.expression(), p_key.expression());
    let layout = JoinLayout::new(&b_rel, &p_rel, Some(&cond), mem).unwrap();
    let order = key_order(&layout).unwrap();
    let probe_runtime = EmittedRelation::derive(p_rel, &[], mem).unwrap();

    let probe_input = ProbeInput::new(probe_runtime, super::BatchShape::Native, None, move |_| {
        Box::pin(async move {
            Ok(Some(Box::new(VecBatches(VecDeque::from(probe_batches))) as rtdb_columnar::BoxBatchCursor))
        })
    });
    let work: Arc<dyn JoinWork> = Arc::new(TestJoinWork {
        memory: Arc::clone(mem),
        spill: Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX).unwrap()),
        build_rows_limit: 1_000_000,
    });
    let mut join = BatchJoin::new(
        BatchInput::native(Box::new(VecBatches(VecDeque::from(build_batches)))),
        probe_input,
        layout,
        order,
        exec.expressions.clone(),
        work,
    )
    .with_kind(kind)
    .with_morsel_config(config);
    if swapped {
        join = join.build_right();
    }
    if count_only {
        join = join.counting_rows();
    }
    drain_cursor(join).await
}

#[test]
fn ordered_filter_soft_miss_with_unclaimed_ranges_discards_the_attempt() {
    let step = 8_192;
    let n = 8 * step;
    let limit = 8 << 20;
    let exec = TestExecution::new(TestOptions::default(), limit);
    let memory = &exec.context.memory;
    let field = plan_field(0, "i", LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let pred = Expr::binary(BinaryOp::Gt, field.expression(), Expr::Literal(Value::I64(0)));
    let program = Program::bind_builtin(&pred, &schema).unwrap();
    let batch = make_batch(vec![
        arrow_col("i", Arc::new(Int64Array::from(vec![1_i64; n])), field.data_type.clone()),
    ], n, memory);
    let config = MorselConfig::with_threads(2).with_morsel_rows(step).with_min_parallel_rows(step);
    let views = 2 * (std::mem::size_of::<Column>() + 256);
    let hold = memory.reserve(limit - memory.used_bytes() - views).unwrap();
    let before = memory.used_bytes();
    assert!(try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, config).unwrap().is_none());
    assert!(try_eval_truth_with_config(&program, &batch, &exec.expressions, config).unwrap().is_none());
    assert_eq!(memory.used_bytes(), before);
    let no_views = memory.reserve(views).unwrap();
    assert!(try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, config).is_err());
    drop((no_views, hold));
    let empty = Expr::binary(BinaryOp::Lt, field.expression(), Expr::Literal(Value::I64(0)));
    let stages = [Program::bind_builtin(&empty, &schema).unwrap()];
    let (batches, counts) = super::vectorized_filter::try_filter_batch_parallel(
        &batch, &stages, &exec.expressions, config,
    ).unwrap().unwrap();
    assert!(batches.is_empty());
    assert_eq!(counts, [0]);
    let all = try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, config).unwrap().unwrap();
    assert_eq!(all.count(), n);
}

#[tokio::test]
async fn morsel_filter_1t_vs_4t_bit_exact_and_fallback() {
    let exec = TestExecution::new(TestOptions::default(), 256 << 20);
    let mem = &exec.context.memory;
    let n = 80_000usize;
    let mut rng = Rng::new(0x5EED_F117);

    let mut i_vals = Vec::with_capacity(n);
    let mut f_vals = Vec::with_capacity(n);
    let mut s_vals = Vec::with_capacity(n);
    let mut b_vals = Vec::with_capacity(n);
    let dict = ["alpha", "beta", "gamma", "delta", "epsilon"];
    for _ in 0..n {
        let r = rng.next_u64();
        i_vals.push(if r & 15 == 0 { None } else { Some((r % 1000) as i64 - 500) });
        f_vals.push(match r % 11 {
            0 => None,
            1 => Some(-0.0),
            2 => Some(0.0),
            3 => Some(f64::NAN),
            4 => Some(f64::INFINITY),
            _ => Some(((r % 200) as f64) - 100.0),
        });
        s_vals.push(if r % 9 == 0 { None } else { Some(dict[(r as usize) % dict.len()]) });
        b_vals.push(if r % 7 == 0 { None } else { Some((r & 1) != 0) });
    }

    let fields = vec![
        plan_field(0, "i", LogicalType::Scalar(ScalarType::I64).maybe()),
        plan_field(1, "f", LogicalType::Scalar(ScalarType::F64).maybe()),
        plan_field(2, "s", LogicalType::Scalar(ScalarType::Utf8).maybe()),
        plan_field(3, "b", LogicalType::Scalar(ScalarType::Bool).maybe()),
    ];
    let schema = Schema::new(fields.clone()).unwrap();
    let batch = make_batch(
        vec![
            arrow_col("i", Arc::new(Int64Array::from(i_vals)), fields[0].data_type.clone()),
            arrow_col("f", Arc::new(Float64Array::from(f_vals)), fields[1].data_type.clone()),
            arrow_col("s", Arc::new(StringArray::from(s_vals)), fields[2].data_type.clone()),
            arrow_col("b", Arc::new(BooleanArray::from(b_vals)), fields[3].data_type.clone()),
        ],
        n,
        mem,
    );

    let pred = Expr::binary(
        BinaryOp::And,
        Expr::binary(
            BinaryOp::Or,
            Expr::binary(BinaryOp::GtEq, fields[0].expression(), Expr::Literal(Value::I64(-100))),
            Expr::unary(UnaryOp::IsNull, fields[1].expression()),
        ),
        Expr::binary(
            BinaryOp::And,
            Expr::binary(BinaryOp::NotEq, fields[1].expression(), Expr::Literal(Value::F64(0.0))),
            Expr::unary(
                UnaryOp::Not,
                Expr::binary(BinaryOp::Eq, fields[2].expression(), Expr::Literal(Value::Utf8("gamma".into()))),
            ),
        ),
    );
    let program = Program::bind_builtin(&pred, &schema).unwrap();

    let serial_cfg = MorselConfig::serial();
    let par_cfg = MorselConfig::with_threads(4);
    // Unaligned morsel size exercises arbitrary bit-offset stitching!
    let odd_cfg = MorselConfig::with_threads(4).with_morsel_rows(3_137).with_min_parallel_rows(6_000);

    let sel_1t = try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, serial_cfg).unwrap().unwrap();
    let sel_4t = try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, par_cfg).unwrap().unwrap();
    let sel_odd = try_eval_predicate_selection_with_config(&program, &batch, &exec.expressions, odd_cfg).unwrap().unwrap();
    assert_eq!(sel_4t.count(), sel_1t.count());
    assert_eq!(sel_odd.count(), sel_1t.count());
    for row in 0..n {
        assert_eq!(sel_4t.contains(row), sel_1t.contains(row), "selection bit mismatch at row {row}");
        assert_eq!(sel_odd.contains(row), sel_1t.contains(row), "odd morsel bit mismatch at row {row}");
    }

    let truth_1t = try_eval_truth_with_config(&program, &batch, &exec.expressions, serial_cfg).unwrap().unwrap();
    let truth_4t = try_eval_truth_with_config(&program, &batch, &exec.expressions, par_cfg).unwrap().unwrap();
    let truth_odd = try_eval_truth_with_config(&program, &batch, &exec.expressions, odd_cfg).unwrap().unwrap();
    assert_eq!(truth_4t, truth_1t);
    assert_eq!(truth_odd, truth_1t);

    // End-to-end BatchFilter parallel execution vs serial execution.
    let f_1t = BatchFilter::new(
        Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()]))),
        schema.clone(),
        pred.clone(),
        exec.expressions.clone(),
    )
    .unwrap()
    .with_morsel_config(serial_cfg);
    let f_4t = BatchFilter::new(
        Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()]))),
        schema.clone(),
        pred.clone(),
        exec.expressions.clone(),
    )
    .unwrap()
    .with_morsel_config(par_cfg);

    let rows_1t = collect_rows(&drain_cursor(f_1t).await.unwrap());
    let rows_4t = collect_rows(&drain_cursor(f_4t).await.unwrap());
    assert_rows_bit_eq(&rows_4t, &rows_1t, "BatchFilter 1T vs 4T");

    // Unsupported arithmetic fallback returns Ok(None) cleanly without spawning threads.
    let fallback_expr = Expr::binary(
        BinaryOp::Gt,
        Expr::binary(BinaryOp::Add, fields[0].expression(), Expr::Literal(Value::I64(1))),
        Expr::Literal(Value::I64(10)),
    );
    let fb_prog = Program::bind_builtin(&fallback_expr, &schema).unwrap();
    assert!(try_eval_predicate_selection_with_config(&fb_prog, &batch, &exec.expressions, par_cfg).unwrap().is_none());

    drop((sel_1t, sel_4t, sel_odd, batch));
    let budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(budget.used_bytes(), 0);
}

#[tokio::test]
async fn morsel_group_by_and_global_agg_1t_vs_4t_bit_exact() {
    let exec = TestExecution::new(TestOptions::default(), 256 << 20);
    let mem = &exec.context.memory;
    let n = 80_000usize;
    let mut rng = Rng::new(0xA66_9A2A);

    let f_ki = plan_field(0, "ki", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_ks = plan_field(1, "ks", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_vi = plan_field(2, "vi", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_vf = plan_field(3, "vf", LogicalType::Scalar(ScalarType::F64).maybe());
    let f_vs = plan_field(4, "vs", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_vb = plan_field(5, "vb", LogicalType::Scalar(ScalarType::Bool).maybe());
    let schema = Schema::new(vec![f_ki.clone(), f_ks.clone(), f_vi.clone(), f_vf.clone(), f_vs.clone(), f_vb.clone()]).unwrap();

    let s_keys = ["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"];
    let v_strs = ["apple", "banana", "cherry", "date", "elderberry", "fig"];
    let mut ki = Vec::with_capacity(n);
    let mut ks = Vec::with_capacity(n);
    let mut vi = Vec::with_capacity(n);
    let mut vf = Vec::with_capacity(n);
    let mut vs = Vec::with_capacity(n);
    let mut vb = Vec::with_capacity(n);
    for _ in 0..n {
        let r = rng.next_u64();
        ki.push(if r % 23 == 0 { None } else { Some((r % 64) as i64) });
        ks.push(if r % 19 == 0 { None } else { Some(s_keys[(r as usize) % s_keys.len()]) });
        vi.push(if r % 13 == 0 { None } else { Some(((r % 20_000) as i64) - 10_000) });
        vf.push(match r % 17 {
            0 => None,
            1 => Some(-0.0),
            2 => Some(0.0),
            3 => Some(f64::NAN),
            _ => Some((((r % 1000) as f64) - 500.0) * 0.125),
        });
        vs.push(if r % 11 == 0 { None } else { Some(v_strs[(r as usize) % v_strs.len()]) });
        vb.push((r % 9 != 0).then_some(r % 4 < 2));
    }

    let batch = make_batch(
        vec![
            arrow_col("ki", Arc::new(Int64Array::from(ki)), f_ki.data_type.clone()),
            arrow_col("ks", Arc::new(StringArray::from(ks)), f_ks.data_type.clone()),
            arrow_col("vi", Arc::new(Int64Array::from(vi)), f_vi.data_type.clone()),
            arrow_col("vf", Arc::new(Float64Array::from(vf)), f_vf.data_type.clone()),
            arrow_col("vs", Arc::new(StringArray::from(vs)), f_vs.data_type.clone()),
            arrow_col("vb", Arc::new(BooleanArray::from(vb)), f_vb.data_type.clone()),
        ],
        n,
        mem,
    );

    let filter_expr = Some(Expr::binary(BinaryOp::Gt, f_vi.expression(), Expr::Literal(Value::I64(-2000))));
    let aggregates = vec![
        AggregateExpr { field: plan_field(10, "c_star", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(11, "c_vi", LogicalType::Scalar(ScalarType::I64)), function: AggregateFunction::Count, argument: Some(f_vi.expression()), distinct: false, filter: filter_expr.clone(), order_by: vec![] },
        AggregateExpr { field: plan_field(12, "sum_vi", LogicalType::Scalar(ScalarType::I64).maybe()), function: AggregateFunction::Sum, argument: Some(f_vi.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(13, "avg_vi", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Average, argument: Some(f_vi.expression()), distinct: false, filter: filter_expr.clone(), order_by: vec![] },
        AggregateExpr { field: plan_field(14, "sum_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Sum, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(15, "avg_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Average, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(16, "min_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Min, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(17, "max_vf", LogicalType::Scalar(ScalarType::F64).maybe()), function: AggregateFunction::Max, argument: Some(f_vf.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(18, "min_vs", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Min, argument: Some(f_vs.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(19, "max_vs", LogicalType::Scalar(ScalarType::Utf8).maybe()), function: AggregateFunction::Max, argument: Some(f_vs.expression()), distinct: false, filter: None, order_by: vec![] },
        AggregateExpr { field: plan_field(20, "every_vb", f_vb.data_type.clone()), function: AggregateFunction::Every, argument: Some(f_vb.expression()), distinct: false, filter: filter_expr, order_by: vec![] },
        AggregateExpr { field: plan_field(21, "any_vb", f_vb.data_type.clone()), function: AggregateFunction::Any, argument: Some(f_vb.expression()), distinct: false, filter: None, order_by: vec![] },
    ];

    let serial_cfg = MorselConfig::serial();
    let par_cfg = MorselConfig::with_threads(4);

    // 1. Global (ungrouped) aggregation: 1T vs 4T bit-exact!
    {
        let out_schema = Schema::new(aggregates.iter().map(|a| a.field.clone()).collect()).unwrap();
        let rel = Arc::new(Relation::new(out_schema, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())),
            groups: vec![],
            aggregates: aggregates.clone(),
        }).unwrap());
        let runtime = super::aggregate::fixtures::EmittedRelation::derive(rel, &[], mem).unwrap();
        let c_1t = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), vec![], aggregates.clone(), Arc::clone(&runtime) as _, exec.clone(),
        ).unwrap().with_morsel_config(serial_cfg);
        let c_4t = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), vec![], aggregates.clone(), runtime as _, exec.clone(),
        ).unwrap().with_morsel_config(par_cfg);

        let r_1t = collect_rows(&drain_cursor(c_1t).await.unwrap());
        let r_4t = collect_rows(&drain_cursor(c_4t).await.unwrap());
        assert_rows_bit_eq(&r_4t, &r_1t, "Global Aggregate 1T vs 4T");
    }

    // 2. Grouped aggregation across SingleI64, SingleUtf8, and Multi(I64, Utf8):
    // verifies BOTH bit-exact aggregate values AND exact first-seen group ordering!
    let group_sets: Vec<(&str, Vec<NamedExpr>)> = vec![
        ("SingleI64", vec![NamedExpr { field: f_ki.clone(), expr: f_ki.expression() }]),
        ("SingleUtf8", vec![NamedExpr { field: f_ks.clone(), expr: f_ks.expression() }]),
        ("Multi(I64,Utf8)", vec![
            NamedExpr { field: f_ki.clone(), expr: f_ki.expression() },
            NamedExpr { field: f_ks.clone(), expr: f_ks.expression() },
        ]),
    ];
    for (label, groups) in group_sets {
        let mut out_fields: Vec<Field> = groups.iter().map(|g| g.field.clone()).collect();
        out_fields.extend(aggregates.iter().map(|a| a.field.clone()));
        let out_schema = Schema::new(out_fields).unwrap();
        let rel = Arc::new(Relation::new(out_schema, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())),
            groups: groups.clone(),
            aggregates: aggregates.clone(),
        }).unwrap());
        let runtime = super::aggregate::fixtures::EmittedRelation::derive(rel, &[], mem).unwrap();
        let c_1t = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), groups.clone(), aggregates.clone(), Arc::clone(&runtime) as _, exec.clone(),
        ).unwrap().with_morsel_config(serial_cfg);
        let c_4t = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), groups, aggregates.clone(), runtime as _, exec.clone(),
        ).unwrap().with_morsel_config(par_cfg);

        let r_1t = collect_rows(&drain_cursor(c_1t).await.unwrap());
        let r_4t = collect_rows(&drain_cursor(c_4t).await.unwrap());
        assert_rows_bit_eq(&r_4t, &r_1t, &format!("GROUP BY {label} 1T vs 4T"));
    }

    drop(batch);
    let budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(budget.used_bytes(), 0);
}

#[tokio::test]
async fn morsel_top_k_1t_vs_4t_bit_exact_with_ties_nulls_and_offsets() {
    let exec = TestExecution::new(TestOptions::default(), 256 << 20);
    let mem = &exec.context.memory;
    let n = 80_000usize;
    let mut rng = Rng::new(0x709_BEEF);

    let f_i = plan_field(0, "ki", LogicalType::Scalar(ScalarType::I64).maybe());
    let f_f = plan_field(1, "kf", LogicalType::Scalar(ScalarType::F64).maybe());
    let f_s = plan_field(2, "ks", LogicalType::Scalar(ScalarType::Utf8).maybe());
    let f_id = plan_field(3, "id", LogicalType::Scalar(ScalarType::I64));
    let schema = Schema::new(vec![f_i.clone(), f_f.clone(), f_s.clone(), f_id.clone()]).unwrap();

    // Intentionally low cardinality keys so there are massive tie groups across morsel boundaries!
    let mut ki = Vec::with_capacity(n);
    let mut kf = Vec::with_capacity(n);
    let mut ks = Vec::with_capacity(n);
    let mut id = Vec::with_capacity(n);
    let words = ["aa", "ab", "ba", "bb", "zzzzzzzz_long_a", "zzzzzzzz_long_b"];
    for r in 0..n {
        let x = rng.next_u64();
        ki.push(if x % 17 == 0 { None } else { Some((x % 32) as i64 - 16) });
        kf.push(match x % 13 {
            0 => None,
            1 => Some(-0.0),
            2 => Some(0.0),
            3 => Some(f64::NAN),
            4 => Some(f64::NEG_INFINITY),
            5 => Some(f64::INFINITY),
            _ => Some(((x % 20) as f64) - 10.0),
        });
        ks.push(if x % 11 == 0 { None } else { Some(words[(x as usize) % words.len()]) });
        id.push(r as i64);
    }

    let batch = make_batch(
        vec![
            arrow_col("ki", Arc::new(Int64Array::from(ki)), f_i.data_type.clone()),
            arrow_col("kf", Arc::new(Float64Array::from(kf)), f_f.data_type.clone()),
            arrow_col("ks", Arc::new(StringArray::from(ks)), f_s.data_type.clone()),
            arrow_col("id", Arc::new(Int64Array::from(id)), f_id.data_type.clone()),
        ],
        n,
        mem,
    );

    let serial_cfg = MorselConfig::serial();
    let par_cfg = MorselConfig::with_threads(4);

    let cases: Vec<(&str, Vec<SortExpr>, u64, u64)> = vec![
        ("i64_asc_ties", vec![SortExpr { expr: f_i.expression(), descending: false, nulls_first: true }], 15, 200),
        ("f64_desc_nulls_last", vec![SortExpr { expr: f_f.expression(), descending: true, nulls_first: false }], 0, 150),
        ("utf8_asc_long_prefix_ties", vec![SortExpr { expr: f_s.expression(), descending: false, nulls_first: false }], 10, 120),
        ("multi_key_ties", vec![
            SortExpr { expr: f_i.expression(), descending: false, nulls_first: false },
            SortExpr { expr: f_s.expression(), descending: true, nulls_first: true },
        ], 25, 300),
    ];

    for (label, order, offset, limit) in cases {
        let s_1t = BatchSort::new(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), order.clone(), Arc::new(exec.clone()), offset, limit,
        ).unwrap().with_morsel_config(serial_cfg);
        let s_4t = BatchSort::new(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(), order, Arc::new(exec.clone()), offset, limit,
        ).unwrap().with_morsel_config(par_cfg);

        let r_1t = collect_rows(&drain_cursor(s_1t).await.unwrap());
        let r_4t = collect_rows(&drain_cursor(s_4t).await.unwrap());
        assert_rows_bit_eq(&r_4t, &r_1t, &format!("Top-K {label} 1T vs 4T"));
    }

    drop(batch);
    let budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(budget.used_bytes(), 0);
}

#[tokio::test]
async fn morsel_primitive_hash_join_1t_vs_4t_bit_exact_all_kinds() {
    let exec = TestExecution::new(TestOptions::default(), 256 << 20);
    let mem = &exec.context.memory;
    let build_n = 2_000usize;
    let probe_n = 65_536usize;
    let mut rng = Rng::new(0x701A_4A54);

    let i64_ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let utf8_ty = LogicalType::Scalar(ScalarType::Utf8).maybe();

    let mut bk_i = Vec::with_capacity(build_n);
    let mut bv_i = Vec::with_capacity(build_n);
    for r in 0..build_n {
        let x = rng.next_u64();
        bk_i.push(if x % 31 == 0 { None } else { Some((x % 1_500) as i64) });
        bv_i.push(r as i64);
    }
    let mut pk_i = Vec::with_capacity(probe_n);
    let mut pv_i = Vec::with_capacity(probe_n);
    for r in 0..probe_n {
        let x = rng.next_u64();
        pk_i.push(if x % 29 == 0 { None } else { Some((x % 2_000) as i64) });
        pv_i.push(r as i64);
    }

    let mk_i64_build = || {
        let mid = build_n / 2;
        vec![
            make_batch(vec![
                arrow_col("bk", Arc::new(Int64Array::from(bk_i[..mid].to_vec())), i64_ty.clone()),
                arrow_col("bv", Arc::new(Int64Array::from(bv_i[..mid].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], mid, mem),
            make_batch(vec![
                arrow_col("bk", Arc::new(Int64Array::from(bk_i[mid..].to_vec())), i64_ty.clone()),
                arrow_col("bv", Arc::new(Int64Array::from(bv_i[mid..].to_vec())), LogicalType::Scalar(ScalarType::I64)),
            ], build_n - mid, mem),
        ]
    };
    let mk_i64_probe = || {
        vec![make_batch(vec![
            arrow_col("pk", Arc::new(Int64Array::from(pk_i.clone())), i64_ty.clone()),
            arrow_col("pv", Arc::new(Int64Array::from(pv_i.clone())), LogicalType::Scalar(ScalarType::I64)),
        ], probe_n, mem)]
    };

    let serial_cfg = MorselConfig::serial();
    let par_cfg = MorselConfig::with_threads(4);

    for (kind, swapped) in [
        (JoinKind::Inner, false),
        (JoinKind::Left, false),
        (JoinKind::Left, true),
        (JoinKind::Right, false),
        (JoinKind::Full, false),
        (JoinKind::Semi, false),
        (JoinKind::Anti, false),
    ] {
        let b_1t = run_primitive_join_with_config(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), kind, swapped, false, &exec, serial_cfg).await.unwrap();
        let b_4t = run_primitive_join_with_config(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), kind, swapped, false, &exec, par_cfg).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&b_4t), &collect_rows(&b_1t), &format!("I64 Join {kind:?} swapped={swapped}"));
    }

    // Inner count_only 1T vs 4T.
    let cnt_1t: usize = run_primitive_join_with_config(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), JoinKind::Inner, false, true, &exec, serial_cfg)
        .await.unwrap().iter().map(|b| b.len).sum();
    let cnt_4t: usize = run_primitive_join_with_config(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), JoinKind::Inner, false, true, &exec, par_cfg)
        .await.unwrap().iter().map(|b| b.len).sum();
    assert_eq!(cnt_4t, cnt_1t);

    // Single join: valid unique build keys AND cardinality violation error!
    let uniq_build = || vec![make_batch(vec![
        arrow_col("bk", Arc::new(Int64Array::from((0..500i64).map(Some).collect::<Vec<_>>())), i64_ty.clone()),
        arrow_col("bv", Arc::new(Int64Array::from((0..500i64).collect::<Vec<_>>())), LogicalType::Scalar(ScalarType::I64)),
    ], 500, mem)];
    let s_1t = run_primitive_join_with_config(i64_ty.clone(), uniq_build(), mk_i64_probe(), JoinKind::Single, false, false, &exec, serial_cfg).await.unwrap();
    let s_4t = run_primitive_join_with_config(i64_ty.clone(), uniq_build(), mk_i64_probe(), JoinKind::Single, false, false, &exec, par_cfg).await.unwrap();
    assert_rows_bit_eq(&collect_rows(&s_4t), &collect_rows(&s_1t), "I64 Single Join 1T vs 4T");

    let err = run_primitive_join_with_config(i64_ty.clone(), mk_i64_build(), mk_i64_probe(), JoinKind::Single, false, false, &exec, par_cfg).await.err().unwrap();
    assert_eq!(err.code, super::errors::CARDINALITY_VIOLATION);

    // Utf8 join 1T vs 4T across Inner, Left, Full, Semi, Anti.
    let bk_s: Vec<Option<String>> = bk_i.iter().map(|o| o.map(|v| format!("key_{v}"))).collect();
    let pk_s: Vec<Option<String>> = pk_i.iter().map(|o| o.map(|v| format!("key_{v}"))).collect();
    let mk_s_build = || vec![make_batch(vec![
        arrow_col("bk", Arc::new(StringArray::from(bk_s.clone())), utf8_ty.clone()),
        arrow_col("bv", Arc::new(Int64Array::from(bv_i.clone())), LogicalType::Scalar(ScalarType::I64)),
    ], build_n, mem)];
    let mk_s_probe = || vec![make_batch(vec![
        arrow_col("pk", Arc::new(StringArray::from(pk_s.clone())), utf8_ty.clone()),
        arrow_col("pv", Arc::new(Int64Array::from(pv_i.clone())), LogicalType::Scalar(ScalarType::I64)),
    ], probe_n, mem)];
    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Full, JoinKind::Semi, JoinKind::Anti] {
        let u_1t = run_primitive_join_with_config(utf8_ty.clone(), mk_s_build(), mk_s_probe(), kind, false, false, &exec, serial_cfg).await.unwrap();
        let u_4t = run_primitive_join_with_config(utf8_ty.clone(), mk_s_build(), mk_s_probe(), kind, false, false, &exec, par_cfg).await.unwrap();
        assert_rows_bit_eq(&collect_rows(&u_4t), &collect_rows(&u_1t), &format!("Utf8 Join {kind:?}"));
    }

    drop((s_1t, s_4t));
    let budget = Arc::clone(&exec.context.memory);
    drop(exec);
    assert_eq!(budget.used_bytes(), 0);
}

/// Groups `keys` in parallel into an empty table and answers whether the table took them, with its number of groups.
fn group_in_parallel(keys: ArrayRef, ty: LogicalType, room: Option<usize>, allowance: Option<usize>) -> (bool, usize) {
    let rows = keys.len();
    let exec = TestExecution::new(TestOptions::default(), 64 << 20);
    let mem = &exec.context.memory;
    let schema = Schema::new(vec![plan_field(0, "k", ty.clone())]).unwrap();
    let batch = make_batch(vec![arrow_col("k", keys, ty)], rows, mem);
    let mut table = super::group_table::GroupTable::try_new(&schema, mem).unwrap().unwrap();
    let held = room.map(|room| mem.reserve((64 << 20) - mem.used_bytes() - room).unwrap());
    let used = mem.used_bytes();
    let config = MorselConfig::with_threads(2).with_morsel_rows(1_024).with_min_parallel_rows(1_024);
    let taken = super::vectorized_agg::try_accumulate_grouped_parallel(
        &batch, &[0], &mut table, &mut [], allowance, &exec, config,
    ).unwrap();
    if !taken { assert_eq!(mem.used_bytes(), used); }
    drop(held);
    (taken, table.len())
}

#[test]
fn a_parallel_grouping_without_the_memory_leaves_the_batch_to_the_serial_pass() {
    let rows = 65_536usize;
    let keys = || Arc::new(Int64Array::from_iter_values(0..rows as i64)) as ArrayRef;
    let ty = || LogicalType::Scalar(ScalarType::I64);
    assert_eq!(group_in_parallel(keys(), ty(), None, None), (true, rows));
    for allowance in [None, Some(32 << 20)] {
        assert_eq!(group_in_parallel(keys(), ty(), Some(rows * 8), allowance), (false, 0));
    }
}

#[test]
fn a_parallel_grouping_counts_the_length_of_text_keys_against_the_spill_allowance() {
    let rows = 8_192usize;
    let keys = || Arc::new(StringArray::from_iter_values((0..rows).map(|row| format!("{row:0256}")))) as ArrayRef;
    let ty = || LogicalType::Scalar(ScalarType::Utf8);
    assert_eq!(group_in_parallel(keys(), ty(), None, Some(3_500_000)), (false, 0));
    assert_eq!(group_in_parallel(keys(), ty(), None, Some(32 << 20)), (true, rows));
}

#[tokio::test]
async fn morsel_cancellation_budget_exhaustion_and_oltp_small_batch_zero_leaks() {
    let n = 65_536usize;
    let par_cfg = MorselConfig::with_threads(4);

    // 1. Cancellation across all 4 parallel operators leaks 0 bytes.
    {
        let exec = TestExecution::new(TestOptions::default(), 128 << 20);
        let mem = &exec.context.memory;
        let f_i = plan_field(0, "i", LogicalType::Scalar(ScalarType::I64));
        let schema = Schema::new(vec![f_i.clone()]).unwrap();
        let batch = make_batch(
            vec![arrow_col("i", Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>())), f_i.data_type.clone())],
            n,
            mem,
        );
        let pred = Expr::binary(BinaryOp::Gt, f_i.expression(), Expr::Literal(Value::I64(100)));
        let prog = Program::bind_builtin(&pred, &schema).unwrap();

        exec.expressions.context.cancellation().cancel();
        let err = try_eval_predicate_selection_with_config(&prog, &batch, &exec.expressions, par_cfg).err().unwrap();
        assert_eq!(err.code, super::errors::QUERY_CANCELLED);

        let agg = vec![AggregateExpr {
            field: plan_field(1, "c", LogicalType::Scalar(ScalarType::I64)),
            function: AggregateFunction::CountStar,
            argument: None,
            distinct: false,
            filter: None,
            order_by: vec![],
        }];
        let out_schema = Schema::new(vec![f_i.clone(), agg[0].field.clone()]).unwrap();
        let rel = Arc::new(Relation::new(out_schema, RelationNode::Aggregate {
            input: Arc::new(Relation::empty(schema.clone())),
            groups: vec![NamedExpr { field: f_i.clone(), expr: f_i.expression() }],
            aggregates: agg.clone(),
        }).unwrap());
        let runtime = super::aggregate::fixtures::EmittedRelation::derive(rel, &[], mem).unwrap();
        let cursor = AggregateCursor::from_batches(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(),
            vec![NamedExpr { field: f_i.clone(), expr: f_i.expression() }],
            agg,
            runtime as _,
            exec.clone(),
        ).unwrap().with_morsel_config(par_cfg);
        let err = drain_cursor(cursor).await.err().unwrap();
        assert_eq!(err.code, super::errors::QUERY_CANCELLED);

        let sort = BatchSort::new(
            BatchInput::native(Box::new(VecBatches(VecDeque::from([batch.try_clone(mem).unwrap()])))),
            schema.clone(),
            vec![SortExpr { expr: f_i.expression(), descending: false, nulls_first: false }],
            Arc::new(exec.clone()),
            0,
            10,
        ).unwrap().with_morsel_config(par_cfg);
        let err = drain_cursor(sort).await.err().unwrap();
        assert_eq!(err.code, super::errors::QUERY_CANCELLED);

        drop(batch);
        let budget = Arc::clone(&exec.context.memory);
        drop(exec);
        assert_eq!(budget.used_bytes(), 0);
    }

    // 2. Tight MemoryBudget exhaustion during parallel join probe leaks 0 bytes.
    {
        let exec = TestExecution::new(TestOptions::default(), 16 << 20);
        let mem = &exec.context.memory;
        let i64_ty = LogicalType::Scalar(ScalarType::I64);
        let build = vec![make_batch(vec![
            arrow_col("bk", Arc::new(Int64Array::from(vec![1i64; 256])), i64_ty.clone()),
            arrow_col("bv", Arc::new(Int64Array::from((0..256i64).collect::<Vec<_>>())), i64_ty.clone()),
        ], 256, mem)];
        let probe = vec![make_batch(vec![
            arrow_col("pk", Arc::new(Int64Array::from(vec![1i64; 65_536])), i64_ty.clone()),
            arrow_col("pv", Arc::new(Int64Array::from((0..65_536i64).collect::<Vec<_>>())), i64_ty.clone()),
        ], 65_536, mem)];
        // 65_536 * 256 = 16.7M output rows exceeds 16 MiB budget -> clean ResourceExhausted, 0 leaked bytes!
        let err = run_primitive_join_with_config(i64_ty, build, probe, JoinKind::Inner, false, false, &exec, par_cfg)
            .await
            .err()
            .unwrap();
        assert!(err.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        let budget = Arc::clone(&exec.context.memory);
        drop(exec);
        assert_eq!(budget.used_bytes(), 0);
    }

    // 3. Small OLTP batch (< min_parallel_rows) stays strictly single-threaded with 0 leaks.
    {
        let exec = TestExecution::new(TestOptions::default(), 16 << 20);
        let mem = &exec.context.memory;
        let small_n = 64usize;
        assert!(!par_cfg.should_parallelize(small_n));
        let f_i = plan_field(0, "i", LogicalType::Scalar(ScalarType::I64));
        let schema = Schema::new(vec![f_i.clone()]).unwrap();
        let batch = make_batch(
            vec![arrow_col("i", Arc::new(Int64Array::from((0..small_n as i64).collect::<Vec<_>>())), f_i.data_type.clone())],
            small_n,
            mem,
        );
        let pred = Expr::binary(BinaryOp::Lt, f_i.expression(), Expr::Literal(Value::I64(20)));
        let prog = Program::bind_builtin(&pred, &schema).unwrap();
        let sel = try_eval_predicate_selection_with_config(&prog, &batch, &exec.expressions, par_cfg).unwrap().unwrap();
        assert_eq!(sel.count(), 20);
        drop((sel, batch));
        let budget = Arc::clone(&exec.context.memory);
        drop(exec);
        assert_eq!(budget.used_bytes(), 0);
    }
}


#[tokio::test]
async fn stock_residual_transfers_its_words_or_declines_the_entire_batch() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let stock = plan_field(0, "stock", LogicalType::Scalar(ScalarType::I64).maybe());
    let schema = Schema::new(vec![stock.clone()]).unwrap();
    let predicate = Expr::binary(BinaryOp::Gt, stock.expression(), Expr::Literal(Value::I64(1)));
    let program = Program::bind_builtin(&predicate, &schema).unwrap();
    let mut values = vec![Some(1); 65];
    values[0] = Some(2);
    values[1] = None;
    values[62] = Some(i64::MIN);
    values[63] = Some(i64::MAX);
    values[64] = Some(2);
    let array: ArrayRef = Arc::new(Int64Array::from(values));
    let batch = make_batch(vec![arrow_col("stock", Arc::clone(&array), stock.data_type.clone())], 65, memory);
    assert_filter_equiv(&predicate, &schema, &batch, &exec, true, "signed stock residual");
    let empty = make_batch(vec![arrow_col("stock", array.slice(0, 0), stock.data_type.clone())], 0, memory);
    assert_filter_equiv(&predicate, &schema, &empty, &exec, true, "empty candidate set");
    let selected = Column::Selected(SelectedColumn::new(
        vec![Some((array, Arc::new(rtdb_columnar::to_field("stock", &stock.data_type).unwrap()),
            Some(stock.data_type.clone()), None)), None],
        Arc::new(vec![(0, 64), (1, 0), (0, 1), (0, 64), (0, 62)]),
    ));
    let sparse = make_batch(vec![selected], 5, memory);
    assert_filter_equiv(&predicate, &schema, &sparse, &exec, false, "missing source");
    let mask = exec.expressions.eval_program_selection(&program, &sparse).unwrap();
    assert_eq!((0..5).filter(|&i| mask.contains(i)).collect::<Vec<_>>(), [0, 3]);
    drop(mask);

    let complete = Expr::binary(
        BinaryOp::And,
        predicate.clone(),
        Expr::binary(
            BinaryOp::Eq,
            Expr::binary(BinaryOp::Add, stock.expression(), Expr::Literal(Value::I64(0))),
            Expr::Literal(Value::I64(2)),
        ),
    );
    assert_filter_equiv(&complete, &schema, &batch, &exec, false, "unsupported second conjunct");
    let filter = BatchFilter::new(
        Box::new(VecBatches(VecDeque::from([batch.try_clone(memory).unwrap(), sparse]))),
        schema, complete, exec.expressions.clone(),
    ).unwrap().with_morsel_config(MorselConfig::serial());
    assert_eq!(collect_rows(&drain_cursor(filter).await.unwrap()), vec![vec![Value::I64(2)]; 4]);

    let bound = rtdb_columnar::PredicateSelection::bitmap_bound(batch.len);
    let baseline = memory.used_bytes();
    for available in [0, bound - 1, bound] {
        let pressure = memory.reserve(memory.available_bytes() - available).unwrap();
        let selection = try_eval_predicate_selection_with_config(
            &program, &batch, &exec.expressions, MorselConfig::serial(),
        ).unwrap();
        if available == bound {
            let mask = selection.unwrap();
            assert_eq!(mask.count(), 3);
            assert_eq!((0..65).filter(|&i| mask.contains(i)).collect::<Vec<_>>(), [0, 63, 64]);
        } else {
            assert!(selection.is_none());
            assert_eq!(memory.available_bytes(), available);
            let error = exec.expressions.eval_program_selection(&program, &batch).err().unwrap();
            assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
        }
        drop(pressure);
        assert_eq!(memory.used_bytes(), baseline);
    }
}
