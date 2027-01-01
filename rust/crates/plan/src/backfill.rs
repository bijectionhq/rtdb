//! The columns that a later definition added to a typed table with a value for the versions written before it.
//!
//! The scan reads the stored cell, and a projection over it shows the value. So every filter, join and aggregate above
//! reads what a typed read shows, and no page is skipped for a stored cell that is not there.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_schema_vocab::{SystemColumn, relation_types::Backfill};
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::{backfill_span::{BackfillSpan, SpanBytes, WRITTEN_VERSION, may_lack_column, missing_means_backfill, reachable_drop}, tests_beneath::guarded_probe, BinaryOp, Expr, Field, NamedExpr, Relation, Scan, ScalarId, TableBinding, TemporalFilter, UnaryOp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod backfill_step;
use backfill_step::{Operand, Predicate, ScanBasis};

/// One backfilled column as a table's binding holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct BackfilledColumn {
    backfill: Backfill,
    /// The type of the stored cells, `Null` where no version stores the column.
    stored: LogicalType,
}

/// The tables of a binding's name that were dropped before its definition. A scan that names a system time can reach their rows.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DroppedTable {
    /// The version of the newest drop. A row written below it is of a dropped table. Zero without a drop.
    pub before: u64,
    /// By the version of the drop that each earlier table followed, its columns that the definition gives another type.
    pub retyped: BTreeMap<u64, BTreeSet<String>>,
}

impl BackfilledColumn {
    fn shown_type(&self) -> LogicalType {
        let value = self.backfill.value.logical_type();
        if missing_means_backfill(self.backfill.required, None) {
            rtdb_lang::types::coalesce_type([self.stored.clone(), value])
        } else {
            LogicalType::join_all(&[value, self.stored.clone()])
        }
    }

    /// A version written before the definition shows the backfill, and every later one its own cell. A required column has
    /// a cell in every later version, so there the missing cell alone tells the versions apart.
    /// Where the scan can reach rows of a table dropped at `dropped`, those show what they store.
    fn shown(&self, stored: Expr, written: &Field, dropped: Option<u64>) -> Result<Expr> {
        let value = Expr::Literal(self.backfill.value.clone());
        if missing_means_backfill(self.backfill.required, dropped) { return Ok(Expr::Coalesce(vec![stored, value])); }
        let span = BackfillSpan { dropped, added: self.backfill.added };
        Ok(Expr::Case { branches: vec![(within(written.expression(), span.bytes())?, value)], otherwise: Box::new(stored) })
    }
}

fn version_of(written: Expr) -> Result<Expr> {
    Expr::call(ScalarId::Substring, vec![written, Expr::Literal(Value::I64(WRITTEN_VERSION))])
}

/// Whether the written basis `written` passes the tests of `span` ([`SpanBytes`]).
fn within(written: Expr, span: SpanBytes) -> Result<Expr> {
    let bound = |op, version, bytes: [u8; 8]| Expr::binary(op, version, Expr::Literal(Value::Binary(bytes.to_vec())));
    let version = version_of(written.clone())?;
    let test = backfill_step::version_test(span);
    let below = bound(test.upper.0, version.clone(), test.upper.1);
    let first = match test.lower {
        Some((op, from)) => bound(op, version, from),
        None => Expr::unary(UnaryOp::IsNull, written),
    };
    Ok(Expr::binary(test.junction, first, below))
}

/// The bytes of a version that a test compares with.
fn literal_bytes(expr: &Expr) -> Option<[u8; 8]> {
    let Expr::Literal(Value::Binary(bytes)) = expr else { return None };
    rtdb_value::record_field::fixed(bytes)
}

/// The written basis and the span that `condition` tests, where [`within`] made it.
fn span_of(condition: &Expr) -> Option<(&Expr, SpanBytes)> {
    let Expr::Binary { op, left, right } = condition else { return None };
    let added = upper_endpoint(right)?;
    let (written, from) = lower_endpoint(left)?;
    if !backfill_step::span_step(*op, from.is_some()) { return None; }
    let span = SpanBytes { from, added };
    within(written.clone(), span).is_ok_and(|made| made == *condition).then_some((written, span))
}

fn lower_endpoint(left: &Expr) -> Option<(&Expr, Option<[u8; 8]>)> {
    Some(match left {
        Expr::Binary { op: BinaryOp::GtEq, left: version, right: from } => {
            let Expr::Call { args, .. } = version.as_ref() else { return None };
            (args.first()?, Some(literal_bytes(from)?))
        }
        Expr::Unary { op: UnaryOp::IsNull, expr: written } => (written.as_ref(), None),
        _ => return None,
    })
}

fn operand(expr: &Expr) -> Operand {
    match expr {
        Expr::Column { .. } => Operand::Column,
        Expr::Literal(_) => Operand::Literal,
        Expr::Parameter { .. } => Operand::Parameter,
        _ => Operand::Computed,
    }
}

/// The stored column and literal carried by a recognized backfill projection.
fn backfill_parts(expr: &Expr) -> Option<(&Expr, &Expr)> {
    let (stored, value, basis) = match expr {
        Expr::Coalesce(items) => {
            let [stored, value] = items.as_slice() else { return None };
            (stored, value, None)
        }
        Expr::Case { branches, otherwise } => {
            let (written, value) = backfill_branch(branches)?;
            (otherwise.as_ref(), value, Some(operand(written)))
        }
        _ => return None,
    };
    backfill_step::projection((operand(stored), stored), (operand(value), value), basis)
}

/// Whether `expr` shows a backfill over a scanned cell. Such an expression fails for no row.
pub(crate) fn shows_backfill(expr: &Expr) -> bool {
    backfill_parts(expr).is_some()
}

/// The test of the stored cells that every row passes whose shown cell passes `predicate`, a comparison of one backfilled
/// output of `expressions` with constants: the stored cell passes it, or the row has none and the backfill passes it. The
/// scan can skip pages by it, and `predicate` stays above to decide.
///
/// It relies on that a row which shows the backfill stores no cell. A definition keeps each column of the one before it
/// (the `evolution` of its declaration), so no version before the one that added a column holds a cell of it.
pub(crate) fn beneath_backfill(predicate: &Expr, expressions: &[NamedExpr]) -> Option<Expr> {
    let (id, stored, value) = backfill_step::probe_parts(compares_with_constants(predicate), || {
        let columns = predicate.referenced_columns();
        let id = *columns.first()?;
        let shown = &expressions.iter().find(|named| named.field.id == id)?.expr;
        let (stored, value) = backfill_step::goes_beneath(columns.len(), backfill_parts(shown))?;
        Some((id, stored, value))
    })?;
    let of = |cell: &Expr| substitute_cell(predicate, id, cell);
    let probe = guarded_probe(stored.data_type() != LogicalType::Null);
    let missing = Expr::binary(probe.guard, Expr::unary(UnaryOp::IsNull, stored.clone()), of(value));
    Some(match probe.alternative {
        None => missing,
        Some(op) => Expr::binary(op, of(stored), missing),
    })
}

fn compares_with_constants(predicate: &Expr) -> bool {
    match predicate {
        Expr::Binary { op, left, right } => binary_constant_test(*op, left, right),
        Expr::In { expr, values, negated } => backfill_step::list_test(
            operand(expr), *negated, values.iter().all(|value| backfill_step::is_constant(operand(value))),
        ),
        _ => false,
    }
}

/// Whether a filter or a row bound over a projection of `expressions` answers the same beneath it: each output is a copy
/// of an input or shows a backfill, so that none fails for a row that the filter leaves out.
pub(crate) fn passes_rows(expressions: &[NamedExpr]) -> bool {
    expressions.iter().all(|named| backfill_step::never_fails(named.is_positional(), shows_backfill(&named.expr)))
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
        if backfill_step::needs_order(backfills.len()) { self.columns.sort_unstable_keys(); }
        self
    }

    /// This binding of a table whose name earlier, dropped tables had.
    pub fn following(mut self, dropped: DroppedTable) -> Self {
        self.dropped = dropped;
        self
    }

    pub fn dropped(&self) -> &DroppedTable { &self.dropped }

    /// Whether a plan made for `other` reads this table as it was made to.
    pub fn reads_as(&self, other: &Self) -> bool {
        backfill_step::reads_alike(
            self.oid, other.oid, self.columns == other.columns,
            self.backfilled == other.backfilled, self.dropped == other.dropped,
        )
    }

    pub fn backfilled(&self) -> &BTreeMap<String, BackfilledColumn> { &self.backfilled }

    /// The type of the column `name` as a scan at `system_time` gives it. A scan that names a system time can reach the rows
    /// of a table that was dropped, which can lack a cell that this one requires.
    pub fn shown_column_type(&self, name: &str, system_time: &TemporalFilter) -> LogicalType {
        let shown = self.backfilled.get(name).map_or_else(|| self.scan_column_type(name), BackfilledColumn::shown_type);
        let dropped = reachable_drop(self.dropped.before, *system_time == TemporalFilter::Default);
        if may_lack_column(dropped, SystemColumn::from_name(name).is_some()) { shown.maybe() } else { shown }
    }

    /// The type of the stored cells of `name`, where it has a backfill.
    pub(crate) fn stored_type(&self, name: &str) -> Option<&LogicalType> { self.backfilled.get(name).map(|column| &column.stored) }

    /// The heap memory of the backfills and of what is known of dropped tables.
    pub fn backfill_bytes(&self) -> Result<usize> {
        let retyped = self.dropped.retyped.values().flatten().fold(0usize, |bytes, name| {
            crate::backfill_span::retyped_bytes(bytes, name.capacity())
        });
        self.backfilled.iter().try_fold(retyped, |bytes, (name, column)| {
            Ok(crate::backfill_span::column_bytes(
                bytes, name.capacity(), size_of::<BackfilledColumn>(),
                column.backfill.value.retained_bytes()?, column.stored.retained_bytes()?,
            ))
        })
    }
}

impl Relation {
    /// Opens `scan`, whose columns are typed as [`TableBinding::shown_column_type`] says, and shows its table's backfills.
    /// The result has the fields of `scan.columns`. `field` makes the fields of the stored cells.
    pub fn shown_scan(scan: Scan, field: impl FnMut(&str, LogicalType) -> Result<Field>) -> Result<Self> {
        let shows = scan.columns.iter().any(|column| scan.table.backfilled.contains_key(&column.name));
        let written = SystemColumn::WrittenBasis.name();
        let existing = scan.columns.iter().find(|column| column.name == written).cloned();
        project_shown(scan, backfill_step::scan_basis(shows, existing), field)
    }
}

fn shown_expression(
    scan: &mut Scan, output: &Field, written: &Field, dropped: Option<u64>,
    field: &mut impl FnMut(&str, LogicalType) -> Result<Field>,
) -> Result<Expr> {
    let Some(column) = scan.table.backfilled.get(&output.name) else { return Ok(output.expression()) };
    let stored = field(&output.name, column.stored.clone())?;
    let expr = column.shown(stored.expression(), written, dropped)?;
    if let Some(scanned) = scan.columns.iter_mut().find(|scanned| scanned.id == output.id) { *scanned = stored; }
    Ok(expr)
}

#[cfg(test)]
mod tests {
    #[test]
    fn backfill_charges_include_each_component_and_saturate_at_any_step() {
        use crate::backfill_span::{column_bytes, retyped_bytes};
        assert_eq!(retyped_bytes(7, 5), 140);
        assert_eq!(retyped_bytes(usize::MAX - 127, 0), usize::MAX);
        assert_eq!(column_bytes(140, 2, 4, 8, 16), 426);
        assert_eq!(column_bytes(usize::MAX, 1, 0, 0, 0), usize::MAX);
        assert_eq!(column_bytes(0, 0, 0, usize::MAX - 256, 1), usize::MAX);
    }

    use rtdb_storage_encoding::{id::TableRef, logical::ScalarType, ordered::StructFields};

    use super::*;
    use crate::{Binder, QualifiedTable, RelationNode};

    const INT: LogicalType = LogicalType::Scalar(ScalarType::I64);

    fn table(required: bool, stored: Option<LogicalType>) -> TableBinding {
        let mut columns = StructFields::from([("a".to_owned(), INT), ("z".to_owned(), INT)]);
        if let Some(stored) = stored { columns.insert("late".into(), stored); }
        TableBinding::new(QualifiedTable { database: "rtdb".into(), table: TableRef::new("app", "t") }, Some(1), columns)
            .with_backfills(&[("late".to_owned(), Backfill { value: Value::I64(7), added: 5, required })].into())
    }

    fn shown(table: TableBinding, names: &[&str]) -> Relation { shown_at(table, names, TemporalFilter::Default) }

    fn shown_at(table: TableBinding, names: &[&str], system_time: TemporalFilter) -> Relation {
        let mut binder = Binder::default();
        let columns = names.iter().map(|name| binder.field(*name, None, table.shown_column_type(name, &system_time)).unwrap()).collect();
        Relation::shown_scan(Scan {
            table, columns, valid_time: TemporalFilter::Default, system_time, clamp_valid_time: false,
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
    fn a_shown_scan_reuses_the_requested_written_basis() {
        let relation = shown(table(false, Some(INT)), &["_rtdb_written_basis", "late"]);
        let RelationNode::Project { input, expressions } = relation.node() else { panic!("{relation:?}") };
        let RelationNode::Scan(scan) = input.node() else { panic!("{input:?}") };
        assert_eq!(scan.columns.len(), 2);
        assert_eq!(expressions[0].field.id, scan.columns[0].id);
        let Expr::Case { branches, .. } = &expressions[1].expr else { panic!("{expressions:?}") };
        let (basis, _) = span_of(&branches[0].0).unwrap();
        assert_eq!(*basis, scan.columns[0].expression());
    }

    #[test]
    fn only_a_scan_that_can_reach_a_dropped_table_makes_its_columns_nullable() {
        for (before, system_time, nullable) in [
            (0, TemporalFilter::All, false), (3, TemporalFilter::Default, false), (3, TemporalFilter::All, true),
        ] {
            let table = table(true, Some(INT)).following(DroppedTable { before, ..Default::default() });
            for name in ["a", "late"] {
                assert_eq!(table.shown_column_type(name, &system_time).nullable(), nullable, "{name} {before} {system_time:?}");
            }
            assert_eq!(table.shown_column_type("_system_from", &system_time), table.scan_column_type("_system_from"));
        }
    }

    #[test]
    fn only_a_reachable_drop_disables_the_required_column_shortcut() {
        for (before, current, expected) in [(0, false, None), (1, true, None), (u64::MAX, false, Some(u64::MAX))] {
            let drop = reachable_drop(before, current);
            assert_eq!(drop, expected);
            assert_eq!(missing_means_backfill(true, drop), expected.is_none());
            assert!(!missing_means_backfill(false, drop));
            assert_eq!(may_lack_column(drop, false), expected.is_some());
            assert!(!may_lack_column(drop, true));
        }
    }

    #[test]
    fn a_scan_that_can_reach_a_dropped_table_fills_only_the_versions_from_the_drop_on() {
        for required in [true, false] {
            let table = table(required, Some(INT)).following(DroppedTable { before: 3, ..Default::default() });
            let relation = shown_at(table, &["late"], TemporalFilter::All);
            let RelationNode::Project { expressions, .. } = relation.node() else { panic!("{relation:?}") };
            let Expr::Case { branches, .. } = &expressions[0].expr else { panic!("{expressions:?}") };
            let [(condition, _)] = branches.as_slice() else { panic!("{branches:?}") };
            assert_eq!(span_of(condition).unwrap().1, BackfillSpan { dropped: Some(3), added: 5 }.bytes());
            assert!(relation.schema().fields()[0].data_type.nullable());
            assert!(passes_rows(expressions));
        }
    }

    /// The truth of a test that [`within`] makes for a row of the written basis `written`.
    fn truth(test: &Expr, written: Option<&[u8]>) -> Option<bool> {
        fn bytes<'a>(expr: &'a Expr, written: Option<&'a [u8]>) -> Option<&'a [u8]> {
            match expr {
                Expr::Literal(Value::Binary(bytes)) => Some(bytes),
                Expr::Column { .. } => written,
                Expr::Call { args, .. } => {
                    let [cell, Expr::Literal(Value::I64(start))] = args.as_slice() else { panic!("{args:?}") };
                    bytes(cell, written).map(|cell| &cell[usize::try_from(*start).unwrap() - 1..])
                }
                other => panic!("{other:?}"),
            }
        }
        match test {
            Expr::Unary { op: UnaryOp::IsNull, expr } => Some(bytes(expr, written).is_none()),
            Expr::Binary { op: BinaryOp::And, left, right } => rtdb_scalar::truth::and(truth(left, written), truth(right, written)),
            Expr::Binary { op: BinaryOp::Or, left, right } => rtdb_scalar::truth::or(truth(left, written), truth(right, written)),
            Expr::Binary { op: BinaryOp::GtEq, left, right } => Some(bytes(left, written)? >= bytes(right, written)?),
            Expr::Binary { op: BinaryOp::Lt, left, right } => Some(bytes(left, written)? < bytes(right, written)?),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_row_shows_the_backfill_exactly_where_its_version_lies_between_the_drop_and_the_definition() {
        let written = Expr::column(crate::ColumnId(1), LogicalType::Scalar(ScalarType::Binary).maybe());
        // Versions whose bytes stand in another order than the numbers would by any one byte.
        let versions = [0, 1, 2, 127, 128, 255, 256, 257, 65_535, 65_536, 1 << 32, (1 << 63) - 1, 1 << 63, u64::MAX - 1, u64::MAX];
        for added in versions {
            for dropped in versions.into_iter().filter(|dropped| *dropped <= added).map(Some).chain([None]) {
                let test = within(written.clone(), BackfillSpan { dropped, added }.bytes()).unwrap();
                let shows = |written: Option<&[u8]>| truth(&test, written) == Some(true);
                assert_eq!(shows(None), dropped.is_none(), "a row without a version is of a dropped table");
                for version in versions {
                    for database in [[0; 16], [255; 16]] {
                        let basis = rtdb_storage_encoding::coord::Cut::new(database, version).to_bytes();
                        let expected = version < added && dropped.is_none_or(|dropped| dropped <= version);
                        assert_eq!(shows(Some(&basis)), expected, "{version} {dropped:?} {added}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_comparison_of_a_backfilled_column_tests_the_stored_cell_and_the_backfill_of_a_missing_one() {
        for required in [true, false] {
            let relation = shown(table(required, Some(INT.maybe())), &["a", "late"]);
            let RelationNode::Project { input, expressions } = relation.node() else { panic!("{relation:?}") };
            let equals = |cell: Expr, value| Expr::binary(BinaryOp::Eq, cell, Expr::Literal(Value::I64(value)));
            let late = expressions[1].field.expression();
            let stored = input.schema().fields()[1].expression();
            let expected = Expr::binary(BinaryOp::Or, equals(stored.clone(), 7), Expr::binary(
                BinaryOp::And, Expr::unary(UnaryOp::IsNull, stored), equals(Expr::Literal(Value::I64(7)), 7),
            ));
            assert_eq!(beneath_backfill(&equals(late.clone(), 7), expressions), Some(expected));
            assert_eq!(beneath_backfill(&equals(expressions[0].field.expression(), 7), expressions), None);
            assert_eq!(beneath_backfill(&Expr::unary(UnaryOp::IsNull, late.clone()), expressions), None);
            assert_eq!(beneath_backfill(&equals(Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), late), 7), expressions), None);
        }
        let relation = shown(table(true, None), &["late"]);
        let RelationNode::Project { expressions, .. } = relation.node() else { panic!("{relation:?}") };
        let late = Expr::binary(BinaryOp::Eq, expressions[0].field.expression(), Expr::Literal(Value::I64(7)));
        assert!(matches!(beneath_backfill(&late, expressions), Some(Expr::Binary { op: BinaryOp::And, .. })));
    }

    #[test]
    fn a_backfill_test_accepts_bound_parameters_but_never_another_column() {
        let column = Expr::column(crate::ColumnId(1), INT);
        let parameter = Expr::Parameter { index: 0, data_type: INT };
        assert!(compares_with_constants(&Expr::binary(BinaryOp::Eq, parameter.clone(), column.clone())));
        assert!(!compares_with_constants(&Expr::binary(BinaryOp::Eq, column.clone(), column.clone())));
        let list = |value| Expr::In { expr: Box::new(column.clone()), values: vec![value], negated: false };
        assert!(compares_with_constants(&list(parameter)));
        assert!(!compares_with_constants(&list(column.clone())));
        assert!(!backfill_step::needs_order(0));
        assert!(backfill_step::needs_order(1));
    }

    #[test]
    fn a_backfill_projection_rejects_parameter_substitutes_and_computed_bases() {
        let column = Expr::column(crate::ColumnId(1), INT);
        let parameter = Expr::Parameter { index: 0, data_type: INT };
        assert!(!shows_backfill(&Expr::Coalesce(vec![column.clone(), parameter])));
        let bytes = LogicalType::Scalar(ScalarType::Binary);
        let basis = Expr::Parameter { index: 1, data_type: bytes };
        let condition = within(basis, BackfillSpan { dropped: None, added: 5 }.bytes()).unwrap();
        assert!(span_of(&condition).is_some());
        assert!(!shows_backfill(&Expr::Case {
            branches: vec![(condition, Expr::Literal(Value::I64(7)))], otherwise: Box::new(column),
        }));
    }

    #[test]
    fn a_null_safe_comparison_never_enters_a_backfill_disjunction() {
        let compare = |op| Expr::binary(op, Expr::column(crate::ColumnId(1), INT), Expr::Literal(Value::I64(7)));
        for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq] {
            assert!(compares_with_constants(&compare(op)));
        }
        for op in [BinaryOp::NotEq, BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom] {
            let either = Expr::binary(BinaryOp::Or, compare(BinaryOp::Eq), compare(op));
            assert!(!compares_with_constants(&either));
        }
    }

    #[test]
    fn a_disjunction_must_test_only_one_backfilled_column() {
        let relation = shown(table(true, None), &["late", "a"]);
        let RelationNode::Project { expressions, .. } = relation.node() else { panic!("{relation:?}") };
        let equals = |at: usize| Expr::binary(
            BinaryOp::Eq, Expr::Literal(Value::I64(7)), expressions[at].field.expression(),
        );
        assert!(beneath_backfill(&Expr::binary(BinaryOp::Or, equals(0), equals(0)), expressions).is_some());
        assert!(beneath_backfill(&Expr::binary(BinaryOp::Or, equals(0), equals(1)), expressions).is_none());
    }

    #[test]
    fn plan_reuse_observes_drops_and_backfill_history() {
        let original = table(true, Some(INT));
        assert!(original.reads_as(&original));
        let mut changed = original.clone();
        changed.dropped.before = 1;
        assert!(!changed.reads_as(&original));
        let mut changed = original.clone();
        changed.backfilled.get_mut("late").unwrap().backfill.added = 7;
        assert!(!changed.reads_as(&original));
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

fn substitute_cell(predicate: &Expr, output: crate::ColumnId, cell: &Expr) -> Expr {
    let mut test = predicate.clone();
    test.rewrite(&mut |expr| {
        if let Expr::Column { id, .. } = expr {
            if backfill_step::replace_backfill_column(id.0, output.0) { *expr = cell.clone(); }
        }
    });
    test
}

fn binary_constant_test(op: BinaryOp, left: &Expr, right: &Expr) -> bool {
    match backfill_step::predicate(op) {
        Predicate::Disjunction => compares_with_constants(left) && compares_with_constants(right),
        Predicate::Comparison => backfill_step::holds_constant(operand(left), operand(right)),
        Predicate::Refuse => false,
    }
}

fn upper_endpoint(right: &Expr) -> Option<[u8; 8]> {
    let Expr::Binary { op: BinaryOp::Lt, right: added, .. } = right else { return None };
    literal_bytes(added)
}

fn backfill_branch(branches: &[(Expr, Expr)]) -> Option<(&Expr, &Expr)> {
    let [(condition, value)] = branches else { return None };
    let (written, _) = span_of(condition)?;
    Some((written, value))
}

fn project_shown(
    mut scan: Scan, basis: ScanBasis<Field>, mut field: impl FnMut(&str, LogicalType) -> Result<Field>,
) -> Result<Relation> {
    let (shown, written) = match basis {
        ScanBasis::Plain => return Relation::scan(scan),
        ScanBasis::Reuse(column) => (scan.columns.clone(), column),
        ScanBasis::Append => {
            let name = SystemColumn::WrittenBasis.name();
            let column = field(name, scan.table.scan_column_type(name).maybe())?;
            let shown = scan.columns.clone();
            scan.columns.push(column.clone());
            (shown, column)
        }
    };
    let dropped = reachable_drop(scan.table.dropped.before, scan.system_time == TemporalFilter::Default);
    let mut expressions = Vec::with_capacity(shown.len());
    for output in shown {
        let expr = shown_expression(&mut scan, &output, &written, dropped, &mut field)?;
        expressions.push(NamedExpr { field: output, expr });
    }
    std::sync::Arc::new(Relation::scan(scan)?).project(expressions)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn rejected_predicates_skip_backfill_inspection() {
    let mut called = false;
    let result = backfill_step::probe_parts(false, || { called = true; Some(1) });
    assert_eq!(result, None);
    assert!(!called);
}
