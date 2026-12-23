//! The columns that a later definition added to a typed table with a value for the versions written before it.
//!
//! The scan reads the stored cell, and a projection over it shows the value. So every filter, join and aggregate above
//! reads what a typed read shows, and no page is skipped for a stored cell that is not there.

use std::collections::BTreeMap;

use rtdb_format::{SystemColumn, relation_types::Backfill};
use rtdb_value::{error::Result, logical::LogicalType, value::Value};

use crate::{BinaryOp, Expr, Field, NamedExpr, Relation, Scan, ScalarId, TableBinding, TemporalFilter, UnaryOp};

/// Where the version begins in a written basis, counted from one: the database id fills the bytes before it.
const WRITTEN_VERSION: i64 = 17;

/// One backfilled column as a table's binding holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct BackfilledColumn {
    backfill: Backfill,
    /// The type of the stored cells, `Null` where no version stores the column.
    stored: LogicalType,
}

impl BackfilledColumn {
    fn shown_type(&self) -> LogicalType {
        let value = self.backfill.value.logical_type();
        if self.backfill.required {
            rtdb_lang::types::coalesce_type([self.stored.clone(), value])
        } else {
            LogicalType::join_all(&[value, self.stored.clone()])
        }
    }

    /// A version written before the definition shows the backfill, and every later one its own cell. A required column has
    /// a cell in every later version, so there the missing cell alone tells the versions apart.
    fn shown(&self, stored: Expr, written: &Field) -> Result<Expr> {
        let value = Expr::Literal(self.backfill.value.clone());
        if self.backfill.required { return Ok(Expr::Coalesce(vec![stored, value])); }
        let predates = predates(written.expression(), self.backfill.added.to_be_bytes().to_vec())?;
        Ok(Expr::Case { branches: vec![(predates, value)], otherwise: Box::new(stored) })
    }
}

/// Whether the version of the written basis `written` lies below `added`. A version without one predates every definition.
fn predates(written: Expr, added: Vec<u8>) -> Result<Expr> {
    let version = Expr::call(ScalarId::Substring, vec![written.clone(), Expr::Literal(Value::I64(WRITTEN_VERSION))])?;
    Ok(Expr::binary(
        BinaryOp::Or, Expr::unary(UnaryOp::IsNull, written),
        Expr::binary(BinaryOp::Lt, version, Expr::Literal(Value::Binary(added))),
    ))
}

/// Whether `expr` shows a backfill over a scanned cell. Such an expression fails for no row.
pub(crate) fn shows_backfill(expr: &Expr) -> bool {
    match expr {
        Expr::Coalesce(items) => matches!(items.as_slice(), [Expr::Column { .. }, Expr::Literal(_)]),
        Expr::Case { branches, otherwise } => {
            let ([(condition, Expr::Literal(_))], Expr::Column { .. }) = (branches.as_slice(), otherwise.as_ref()) else { return false };
            let Expr::Binary { op: BinaryOp::Or, left, right } = condition else { return false };
            let Expr::Unary { op: UnaryOp::IsNull, expr: written } = left.as_ref() else { return false };
            let Expr::Binary { op: BinaryOp::Lt, right: added, .. } = right.as_ref() else { return false };
            let (Expr::Column { .. }, Expr::Literal(Value::Binary(added))) = (written.as_ref(), added.as_ref()) else { return false };
            predates(written.as_ref().clone(), added.clone()).is_ok_and(|expected| expected == *condition)
        }
        _ => false,
    }
}

/// Whether a filter or a row bound over a projection of `expressions` answers the same beneath it: each output is a copy
/// of an input or shows a backfill, so that none fails for a row that the filter leaves out.
pub(crate) fn passes_rows(expressions: &[NamedExpr]) -> bool {
    expressions.iter().all(|named| named.is_positional() || shows_backfill(&named.expr))
}

impl TableBinding {
    /// This binding with the backfills of its definition at the read's cut. A column that no version stores yet is added.
    pub fn with_backfills(mut self, backfills: &BTreeMap<String, Backfill>) -> Self {
        for (name, backfill) in backfills {
            let stored = self.columns.get(name).cloned().unwrap_or(LogicalType::Null);
            let column = BackfilledColumn { backfill: backfill.clone(), stored };
            self.columns.insert(name.clone(), column.shown_type());
            self.backfilled.insert(name.clone(), column);
        }
        if !backfills.is_empty() { self.columns.sort_unstable_keys(); }
        self
    }

    /// This binding of a table whose name an earlier, dropped table had.
    pub fn following_drop(mut self, follows_drop: bool) -> Self {
        self.follows_drop = follows_drop;
        self
    }

    /// Whether a plan made for `other` reads this table as it was made to.
    pub fn reads_as(&self, other: &Self) -> bool {
        self.oid == other.oid && self.columns == other.columns && self.backfilled == other.backfilled && self.follows_drop == other.follows_drop
    }

    pub fn backfilled(&self) -> &BTreeMap<String, BackfilledColumn> { &self.backfilled }

    /// The type of the column `name` as a scan at `system_time` gives it. A scan that names a system time can reach the rows
    /// of a table that was dropped, which can lack a cell that this one requires.
    pub fn shown_column_type(&self, name: &str, system_time: &TemporalFilter) -> LogicalType {
        let shown = self.backfilled.get(name).map_or_else(|| self.scan_column_type(name), BackfilledColumn::shown_type);
        let reaches_dropped = self.follows_drop && *system_time != TemporalFilter::Default;
        if reaches_dropped && SystemColumn::from_name(name).is_none() { shown.maybe() } else { shown }
    }

    /// The type of the stored cells of `name`, where it has a backfill.
    pub(crate) fn stored_type(&self, name: &str) -> Option<&LogicalType> { self.backfilled.get(name).map(|column| &column.stored) }

    /// The heap memory of the backfills.
    pub fn backfill_bytes(&self) -> Result<usize> {
        self.backfilled.iter().try_fold(0usize, |bytes, (name, column)| {
            Ok(bytes.saturating_add(name.capacity()).saturating_add(size_of::<BackfilledColumn>()).saturating_add(256)
                .saturating_add(column.backfill.value.retained_bytes()?).saturating_add(column.stored.retained_bytes()?))
        })
    }
}

impl Relation {
    /// Opens `scan`, whose columns are typed as [`TableBinding::shown_column_type`] says, and shows its table's backfills.
    /// The result has the fields of `scan.columns`. `field` makes the fields of the stored cells.
    pub fn shown_scan(mut scan: Scan, mut field: impl FnMut(&str, LogicalType) -> Result<Field>) -> Result<Self> {
        if !scan.columns.iter().any(|column| scan.table.backfilled.contains_key(&column.name)) { return Self::scan(scan); }
        let shown = scan.columns.clone();
        let written = SystemColumn::WrittenBasis.name();
        let written = match scan.columns.iter().find(|column| column.name == written) {
            Some(column) => column.clone(),
            None => {
                let column = field(written, scan.table.scan_column_type(written).maybe())?;
                scan.columns.push(column.clone());
                column
            }
        };
        let mut expressions = Vec::with_capacity(shown.len());
        for output in shown {
            let expr = match scan.table.backfilled.get(&output.name) {
                None => output.expression(),
                Some(column) => {
                    let stored = field(&output.name, column.stored.clone())?;
                    let expr = column.shown(stored.expression(), &written)?;
                    if let Some(scanned) = scan.columns.iter_mut().find(|scanned| scanned.id == output.id) { *scanned = stored; }
                    expr
                }
            };
            expressions.push(NamedExpr { field: output, expr });
        }
        std::sync::Arc::new(Self::scan(scan)?).project(expressions)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{id::TableRef, logical::ScalarType, ordered::StructFields};

    use super::*;
    use crate::{Binder, QualifiedTable, RelationNode};

    const INT: LogicalType = LogicalType::Scalar(ScalarType::I64);

    fn table(required: bool, stored: Option<LogicalType>) -> TableBinding {
        let mut columns = StructFields::from([("a".to_owned(), INT), ("z".to_owned(), INT)]);
        if let Some(stored) = stored { columns.insert("late".into(), stored); }
        TableBinding::new(QualifiedTable { database: "rtdb".into(), table: TableRef::new("app", "t") }, Some(1), columns)
            .with_backfills(&[("late".to_owned(), Backfill { value: Value::I64(7), added: 5, required })].into())
    }

    fn shown(table: TableBinding, names: &[&str]) -> Relation {
        let mut binder = Binder::default();
        let columns = names.iter().map(|name| binder.field(*name, None, table.shown_column_type(name, &TemporalFilter::Default)).unwrap()).collect();
        Relation::shown_scan(Scan {
            table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default, clamp_valid_time: false,
            access: Default::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
        }, |name, ty| binder.field(name, None, ty)).unwrap()
    }

    #[test]
    fn a_required_backfilled_column_is_never_null_whether_or_not_a_version_stores_it() {
        for stored in [None, Some(INT), Some(INT.maybe())] {
            let table = table(true, stored.clone());
            assert_eq!(table.columns["late"], INT, "{stored:?}");
            assert_eq!(table.scan_column_type("late"), stored.unwrap_or(LogicalType::Null));
            assert_eq!(table.columns.keys().collect::<Vec<_>>(), ["a", "late", "z"]);
        }
        assert_eq!(table(false, Some(INT.maybe())).columns["late"], INT.maybe());
    }

    #[test]
    fn a_shown_scan_has_the_fields_of_its_table_and_reads_the_stored_cells_under_others() {
        for required in [true, false] {
            let table = table(required, Some(INT.maybe()));
            let relation = shown(table.clone(), &["a", "late"]);
            let RelationNode::Project { input, expressions } = relation.node() else { panic!("{relation:?}") };
            let RelationNode::Scan(scan) = input.node() else { panic!("{input:?}") };
            assert!(passes_rows(expressions));
            assert_eq!(expressions[0].expr, scan.columns[0].expression());
            assert_eq!(relation.schema().fields()[1].data_type, table.columns["late"]);
            assert_eq!(expressions[1].expr.data_type(), table.columns["late"]);
            assert_eq!((scan.columns[1].name.as_str(), &scan.columns[1].data_type), ("late", &INT.maybe()));
            assert_ne!(scan.columns[1].id, expressions[1].field.id);
            assert_eq!(scan.columns[2].name, "_rtdb_written_basis");
            assert!(scan.columns[2].data_type.nullable());
        }
    }

    #[test]
    fn only_a_scan_that_can_reach_a_dropped_table_makes_its_columns_nullable() {
        for (follows_drop, system_time, nullable) in [
            (false, TemporalFilter::All, false), (true, TemporalFilter::Default, false), (true, TemporalFilter::All, true),
        ] {
            let table = table(true, Some(INT)).following_drop(follows_drop);
            for name in ["a", "late"] {
                assert_eq!(table.shown_column_type(name, &system_time).nullable(), nullable, "{name} {follows_drop} {system_time:?}");
            }
            assert_eq!(table.shown_column_type("_system_from", &system_time), table.scan_column_type("_system_from"));
        }
    }

    #[test]
    fn a_scan_of_no_backfilled_column_stays_a_scan() {
        assert!(matches!(shown(table(true, None), &["a", "z"]).node(), RelationNode::Scan(_)));
    }

    #[test]
    fn an_expression_that_can_fail_does_not_pass_as_a_backfill() {
        let column = Expr::column(crate::ColumnId(1), INT);
        let divide = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), column.clone());
        assert!(!shows_backfill(&divide));
        assert!(!shows_backfill(&Expr::Coalesce(vec![divide.clone(), Expr::Literal(Value::I64(1))])));
        assert!(!shows_backfill(&Expr::Case { branches: vec![(divide, Expr::Literal(Value::I64(1)))], otherwise: Box::new(column) }));
    }
}
