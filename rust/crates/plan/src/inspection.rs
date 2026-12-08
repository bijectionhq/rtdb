use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::BoxBatchCursor;
use rtdb_value::{
    error::{Anomaly, Result},
    value::Value,
};
use serde::{Deserialize, Serialize};

use crate::{BinaryOp, Expr, Field, Scan, VirtualRelationId, access::IdentityParameters};

/// Half-open `msg_id` range `[from, to)` validated at plan/bind time for log inspection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogBounds {
    pub from: i64,
    pub to: i64,
}

/// Narrow log-inspection request served by the cell's log-inspection provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InspectionRequest {
    SourceLog { bounds: LogBounds, tx_ops: bool },
    ReplicaLog { bounds: LogBounds },
}

/// Plan-time bound expressions extracted from `msg_id` predicates on a log-inspection scan.
#[derive(Clone, Debug, PartialEq)]
pub struct LogBoundSpec {
    clauses: Vec<(BinaryOp, LogBoundTerm)>,
}

#[derive(Clone, Debug, PartialEq)]
enum LogBoundTerm {
    Literal(i64),
    Parameter(usize),
}

impl LogBoundSpec {
    /// Extracts and validates typed `msg_id` bounds from `scan` at plan/bind time.
    pub fn bind(scan: &Scan) -> Result<Self> {
        let Some(column) = scan.columns.iter().find(|field| field.name == "msg_id") else {
            return Err(missing_log_bounds());
        };
        let mut clauses = Vec::new();
        let mut has_lower = false;
        let mut has_upper = false;
        for predicate in &scan.predicates {
            collect_msg_id_bounds(predicate, column.id, &mut clauses, &mut has_lower, &mut has_upper)?;
        }
        if !has_lower || !has_upper {
            return Err(missing_log_bounds());
        }
        Ok(Self { clauses })
    }

    /// Resolves bound literal and parameter terms to a concrete `[from, to)` range.
    pub fn resolve(&self, parameters: &(impl IdentityParameters + ?Sized)) -> Result<LogBounds> {
        let mut lower: Option<i64> = None;
        let mut upper: Option<i64> = None;
        for (op, term) in &self.clauses {
            let value = match term {
                LogBoundTerm::Literal(value) => *value,
                LogBoundTerm::Parameter(index) => {
                    if let Some(cell) = parameters.arrow_cell(*index) {
                        if cell.is_null()? {
                            continue;
                        }
                        cell.signed_integer().ok_or_else(invalid_bound)?
                    } else {
                        let Some(value) = parameters.known(*index) else {
                            return Err(invalid_bound());
                        };
                        if matches!(value, Value::Null | Value::Undefined) {
                            continue;
                        }
                        integer_value(value)?
                    }
                }
            };
            let next = || {
                value
                    .checked_add(1)
                    .ok_or_else(|| Anomaly::incorrect("rtdb.plan/inspection-bound", "Inclusive bound exceeds signed position range"))
            };
            let (lo, hi) = match op {
                BinaryOp::Eq => (Some(value), Some(next()?)),
                BinaryOp::Gt => (Some(next()?), None),
                BinaryOp::GtEq => (Some(value), None),
                BinaryOp::Lt => (None, Some(value)),
                BinaryOp::LtEq => (None, Some(next()?)),
                _ => (None, None),
            };
            if let Some(lo) = lo {
                lower = Some(lower.map_or(lo, |old| old.max(lo)));
            }
            if let Some(hi) = hi {
                upper = Some(upper.map_or(hi, |old| old.min(hi)));
            }
        }
        let (from, to) = lower.zip(upper).ok_or_else(missing_log_bounds)?;
        Ok(LogBounds { from, to })
    }
}

fn collect_msg_id_bounds(
    predicate: &Expr,
    column_id: crate::ColumnId,
    out: &mut Vec<(BinaryOp, LogBoundTerm)>,
    has_lower: &mut bool,
    has_upper: &mut bool,
) -> Result<()> {
    let Expr::Binary { op, left, right } = predicate else {
        return Ok(());
    };
    if *op == BinaryOp::And {
        collect_msg_id_bounds(left, column_id, out, has_lower, has_upper)?;
        collect_msg_id_bounds(right, column_id, out, has_lower, has_upper)?;
        return Ok(());
    }
    if !matches!(op, BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) {
        return Ok(());
    }
    let (op, expr) = match (left.as_ref(), right.as_ref()) {
        (Expr::Column { id, .. }, constant) if *id == column_id => (*op, constant),
        (constant, Expr::Column { id, .. }) if *id == column_id => (flip(*op), constant),
        _ => return Ok(()),
    };
    let term = match expr {
        Expr::Literal(Value::Null | Value::Undefined) => return Ok(()),
        Expr::Literal(value) => LogBoundTerm::Literal(integer_value(value)?),
        Expr::Parameter { index, .. } => LogBoundTerm::Parameter(*index),
        _ => return Ok(()),
    };
    match op {
        BinaryOp::Eq => {
            *has_lower = true;
            *has_upper = true;
        }
        BinaryOp::Gt | BinaryOp::GtEq => *has_lower = true,
        BinaryOp::Lt | BinaryOp::LtEq => *has_upper = true,
        _ => {}
    }
    out.push((op, term));
    Ok(())
}

fn flip(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        other => other,
    }
}

fn integer_value(value: &Value) -> Result<i64> {
    rtdb_value::numeric::integer(value)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(invalid_bound)
}

fn invalid_bound() -> Anomaly {
    Anomaly::incorrect("rtdb.plan/inspection-bound", "Log bounds must be integers")
}

fn missing_log_bounds() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.plan/missing-log-bounds",
        "Queries on log tables require msg_id bounds (e.g. WHERE msg_id = N or WHERE msg_id BETWEEN x AND y)",
    )
}

/// Passive port producing batches for a virtual-relation family.
#[async_trait]
pub trait VirtualRelation: Send + Sync {
    async fn open(
        &self,
        id: VirtualRelationId,
        scan: &Scan,
        memory: &Arc<MemoryBudget>,
        batch_rows: usize,
    ) -> Result<BoxBatchCursor>;
}

/// Narrow passive cell port serving log inspection (`xt.source_log_msgs`, `xt.replica_log_msgs`).
#[async_trait]
pub trait LogInspection: Send + Sync {
    async fn open_inspection(
        &self,
        database: &str,
        request: InspectionRequest,
        projection: &[Field],
        memory: &Arc<MemoryBudget>,
        batch_rows: usize,
    ) -> Result<BoxBatchCursor>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnId, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
    use rtdb_columnar::ArrowCell;
    use rtdb_value::{
        id::TableRef,
        logical::{LogicalType, ScalarType},
    };

    struct SliceParams<'a>(&'a [Value]);
    impl IdentityParameters for SliceParams<'_> {
        fn known(&self, index: usize) -> Option<&Value> { self.0.get(index) }
        fn arrow_cell(&self, _: usize) -> Option<ArrowCell<'_>> { None }
    }

    fn log_scan(predicates: Vec<Expr>) -> Scan {
        let msg_id = Field {
            id: ColumnId(0),
            name: "msg_id".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        Scan {
            table: TableBinding::new(
                QualifiedTable { database: "xtdb".into(), table: TableRef::new("xt", "source_log_msgs") },
                None,
                Default::default(),
            ),
            columns: vec![msg_id],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: ScanAccess::default(),
            predicates,
            nullness: Default::default(),
        }
    }

    #[test]
    fn log_bounds_refuse_missing_or_half_bounded_predicates_at_bind_time() {
        let col = Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64));
        assert_eq!(LogBoundSpec::bind(&log_scan(vec![])).unwrap_err().code, "rtdb.plan/missing-log-bounds");
        assert_eq!(
            LogBoundSpec::bind(&log_scan(vec![Expr::binary(BinaryOp::Gt, col.clone(), Expr::Literal(Value::I64(10)))])).unwrap_err().code,
            "rtdb.plan/missing-log-bounds"
        );
        let spec = LogBoundSpec::bind(&log_scan(vec![
            Expr::binary(BinaryOp::Gt, col.clone(), Expr::Literal(Value::I64(10))),
            Expr::binary(BinaryOp::Lt, col, Expr::Literal(Value::I64(20))),
        ])).unwrap();
        assert_eq!(spec.resolve(&SliceParams(&[])).unwrap(), LogBounds { from: 11, to: 20 });
    }
}
