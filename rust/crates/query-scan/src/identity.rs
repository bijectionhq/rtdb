use std::collections::BTreeSet;

use arrow_array::{Array, cast::AsArray};
use arrow_schema::DataType;
use rtdb_columnar::ArrowCell;
use rtdb_plan::{Expr, Scan};
use {rtdb_value::{id::{EntityId, Iid}, value::Value}, rtdb_keys::lineage::TableIids};

/// A scan's borrowed parameter cells for narrowing an identity lookup.
pub trait IdentityParameters {
    fn known(&self, index: usize) -> Option<&Value>;
    fn arrow_cell(&self, index: usize) -> Option<ArrowCell<'_>>;
}

/// The IIDs an `_id` predicate selects, as the reference's scan narrows to them: `_id = v`, or an OR of such, with every
/// `v` a literal or parameter of an ID type. `None` where some `v` can't be proven to name known IIDs — `_id = 7.0` still
/// matches the integer ID 7 — so the scan reads every IID; the predicate itself is applied either way.
pub fn id_selection(scan: &Scan, parameters: &(impl IdentityParameters + ?Sized), table_iids: &TableIids) -> Option<std::collections::BTreeSet<Iid>> {
    let id = scan.columns.iter().find(|field| field.name == "_id")?.id;
    let eid = |expr: &Expr| -> Option<EntityId> {
        if let Some(uuid) = uuid_constant(expr, parameters) { return Some(EntityId::Uuid(uuid)); }
        let value = match expr {
            Expr::Literal(value) => value,
            Expr::Parameter { index, .. } => {
                if let Some(cell) = parameters.arrow_cell(*index) { return arrow_parameter_id(cell); }
                parameters.known(*index)?
            }
            _ => return None,
        };
        value.entity_id().ok()
    };
    let equality = |expr: &Expr| {
        let Expr::Binary { op: rtdb_plan::BinaryOp::Eq, left, right } = expr else { return None };
        match (left.as_ref(), right.as_ref()) {
            (Expr::Column { id: column, .. }, value) | (value, Expr::Column { id: column, .. }) if *column == id => eid(value),
            _ => None,
        }
    };
    fn disjuncts<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
        match expr { Expr::Binary { op: rtdb_plan::BinaryOp::Or, left, right } => { disjuncts(left, out); disjuncts(right, out); } other => out.push(other) }
    }
    scan.predicates.iter().filter(|predicate| predicate.referenced_columns() == std::collections::BTreeSet::from([id])).find_map(|predicate| {
        let mut clauses = Vec::new();
        disjuncts(predicate, &mut clauses);
        let mut iids = std::collections::BTreeSet::new();
        for clause in clauses {
            if let Expr::Call { name, args, .. } = clause
                && name.is(rtdb_plan::BuiltinFunction::IdEqAny)
                && let [Expr::Column { id: column, .. }, Expr::Parameter { index, .. }] = args.as_slice()
                && *column == id
            {
                collect_array_iids(parameters, *index, table_iids, &mut iids)?;
                continue;
            }
            iids.insert(table_iids.of(&equality(clause)?));
        }
        Some(iids)
    })
}

fn collect_array_iids(parameters: &(impl IdentityParameters + ?Sized), index: usize, table_iids: &TableIids, iids: &mut BTreeSet<Iid>) -> Option<()> {
    const LIMIT: usize = 4096;
    if let Some(array) = parameters.arrow_cell(index) {
        if array.is_null().ok()? { return Some(()); }
        let cells = array.list()?;
        if cells.len() > LIMIT { return None; }
        for cell in cells {
            let cell = cell.physical().ok()?;
            if !cell.is_null().ok()? { iids.insert(table_iids.of(&arrow_parameter_id(cell)?)); }
        }
    } else {
        let parameter = parameters.known(index)?;
        if matches!(parameter, Value::Null | Value::Undefined) { return Some(()); }
        let Value::List(_) = parameter else { return None; };
        let values = parameter.list_view()?;
        if values.len() > LIMIT { return None; }
        for value in values.iter() {
            if !matches!(value.as_ref(), Value::Null | Value::Undefined) { iids.insert(table_iids.of(&value.entity_id().ok()?)); }
        }
    }
    Some(())
}
/// The UUID a literal or parameter is, or that the cast of a string one to UUID gives, which is how `UUID '...'` is bound.
fn uuid_constant(expr: &Expr, parameters: &(impl IdentityParameters + ?Sized)) -> Option<[u8; 16]> {
    fn constant<'v>(expr: &'v Expr, parameters: &'v (impl IdentityParameters + ?Sized)) -> Option<&'v Value> {
        match expr { Expr::Literal(value) => Some(value), Expr::Parameter { index, .. } => parameters.known(*index), _ => None }
    }
    let uuid = rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Uuid);
    let (operand, cast) = match expr {
        Expr::Cast { expr, target: rtdb_plan::CastTarget::Fixed(target) } if *target == uuid => (expr.as_ref(), true),
        _ => (expr, false),
    };
    if let Expr::Parameter { index, .. } = operand && let Some(cell) = parameters.arrow_cell(*index) {
        let cell = identity_parameter_cell(cell)?;
        if cell.array.is_null(cell.row) { return None; }
        let extension = cell.field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY).map(String::as_str);
        return match (cell.field.data_type(), extension, cast) {
            (DataType::FixedSizeBinary(16), Some("uuid"), _) => cell.array.as_fixed_size_binary().value(cell.row).try_into().ok(),
            (DataType::Utf8, None, true) => match EntityId::uuid(cell.array.as_string::<i32>().value(cell.row)).ok()? {
                EntityId::Uuid(bytes) => Some(bytes),
                _ => None,
            },
            _ => None,
        };
    }
    let value = match expr {
        Expr::Cast { expr, target: rtdb_plan::CastTarget::Fixed(target) } if *target == uuid => match constant(expr, parameters)? {
            Value::Utf8(text) => return match EntityId::uuid(text).ok()? { EntityId::Uuid(bytes) => Some(bytes), _ => None },
            value => value,
        },
        expr => constant(expr, parameters)?,
    };
    match value { Value::Uuid(bytes) => Some(*bytes), _ => None }
}

fn identity_parameter_cell(cell: ArrowCell<'_>) -> Option<ArrowCell<'_>> {
    if let DataType::RunEndEncoded(_, child) = cell.field.data_type()
        && child.data_type() == &DataType::Utf8
        && cell.field.metadata().is_empty() && child.metadata().is_empty()
    {
        return cell.physical().ok();
    }
    Some(cell)
}

fn arrow_parameter_id(cell: ArrowCell<'_>) -> Option<EntityId> {
    let cell = identity_parameter_cell(cell)?;
    if cell.array.is_null(cell.row) { return None; }
    let extension = cell.field.metadata().get(rtdb_columnar::EXTENSION_NAME_KEY).map(String::as_str);
    match (cell.field.data_type(), extension) {
        (DataType::FixedSizeBinary(16), Some("uuid")) => Some(EntityId::Uuid(cell.array.as_fixed_size_binary().value(cell.row).try_into().ok()?)),
        (DataType::Utf8, None) => Some(EntityId::String(cell.array.as_string::<i32>().value(cell.row).to_owned())),
        (DataType::Utf8, Some("xt/clj-keyword")) => Some(EntityId::Keyword(rtdb_value::id::Keyword::from_name(cell.array.as_string::<i32>().value(cell.row)))),
        _ => cell.signed_integer().map(EntityId::Integer),
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    impl IdentityParameters for [Value] {
        fn known(&self, index: usize) -> Option<&Value> { self.get(index) }
        fn arrow_cell(&self, _: usize) -> Option<ArrowCell<'_>> { None }
    }
    use rtdb_plan::{ColumnId, Field, QualifiedTable, TemporalFilter};
    use rtdb_value::{logical::{LogicalType, ScalarType}, id::TableRef};

    #[test]
    fn an_id_equality_or_disjunction_narrows_the_scan_only_when_every_value_names_known_iids() {
        let id = Field { id: ColumnId(0), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
        let table = rtdb_plan::TableBinding::new(QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") }, None, Default::default());
        let iids = rtdb_testkit::keys::lineage_keys().table(&table.name.table);
        let scan = |predicate: Expr| Scan { table: table.clone(), columns: vec![id.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: vec![predicate], nullness: Default::default(), };
        let equals = |value: Expr| Expr::binary(rtdb_plan::BinaryOp::Eq, id.expression(), value);
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let iid = |value: Value| iids.of(&value.entity_id().unwrap());
        let select = |scan: &Scan, parameters: &[Value]| id_selection(scan, parameters, &iids);
        assert_eq!(select(&scan(equals(Expr::Literal(Value::I64(7)))), &[]), Some([iid(Value::I64(7))].into()));
        let either = Expr::binary(rtdb_plan::BinaryOp::Or, equals(Expr::Literal(Value::I64(7))), Expr::binary(rtdb_plan::BinaryOp::Eq, parameter.clone(), id.expression()));
        assert_eq!(select(&scan(either.clone()), &[Value::Utf8("seven".into())]), Some([iid(Value::I64(7)), iid(Value::Utf8("seven".into()))].into()));
        assert_eq!(select(&scan(equals(Expr::Literal(Value::F64(7.0)))), &[]), None, "7.0 still matches the integer ID 7");
        assert_eq!(select(&scan(either), &[Value::Null]), None);
        let range = Expr::binary(rtdb_plan::BinaryOp::Lt, id.expression(), Expr::Literal(Value::I64(7)));
        assert_eq!(select(&scan(range), &[]), None);

        let any = scan(Expr::Call { name: "_id_eq_any".into(), args: vec![id.expression(), parameter],
            return_type: LogicalType::Scalar(ScalarType::Bool).maybe() });
        let select_any = |values| select(&any, &[Value::list(values)]);
        assert_eq!(select_any(vec![Value::I64(7), Value::Null, Value::I64(7), Value::I64(9)]),
            Some([iid(Value::I64(7)), iid(Value::I64(9))].into()));
        assert_eq!(select_any(vec![Value::Null]), Some(BTreeSet::new()));
        assert_eq!(select_any(vec![Value::F64(7.0)]), None);
    }

    #[test]
    fn keyword_and_uuid_id_equalities_select_the_one_keyed_iid_their_table_writes() {
        let table = rtdb_plan::TableBinding::new(QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") }, None, Default::default());
        let iids = rtdb_testkit::keys::lineage_keys().table(&table.name.table);
        let scan = |data_type: ScalarType, value: Expr| {
            let id = Field { id: ColumnId(0), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(data_type) };
            Scan { table: table.clone(), columns: vec![id.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
                clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: vec![Expr::binary(rtdb_plan::BinaryOp::Eq, id.expression(), value)],
                nullness: Default::default(), }
        };
        let solo = iids.of(&EntityId::Keyword(rtdb_value::id::Keyword::from_name("solo")));
        let keyword = scan(ScalarType::Keyword, Expr::Literal(Value::Keyword(rtdb_value::id::Keyword::from_name("solo"))));
        assert_eq!(id_selection(&keyword, &[] as &[Value], &iids), Some([solo].into()));

        let field = arrow_schema::Field::new("?_0", DataType::Utf8, false)
            .with_metadata([(rtdb_columnar::EXTENSION_NAME_KEY.into(), "xt/clj-keyword".into())].into());
        let array = arrow_array::StringArray::from(vec!["solo"]);
        let cell = ArrowCell { field: &field, array: &array, row: 0 };
        assert_eq!(arrow_parameter_id(cell).map(|id| iids.of(&id)), Some(solo));

        let uuid = LogicalType::Scalar(ScalarType::Uuid);
        let typed = Expr::Cast { expr: Box::new(Expr::Literal(Value::Utf8("00000000-0000-0000-0000-00000000000a".into()))), target: rtdb_plan::CastTarget::Fixed(uuid) };
        let selected = iids.of(&EntityId::Uuid(10u128.to_be_bytes()));
        assert_eq!(id_selection(&scan(ScalarType::Uuid, typed), &[] as &[Value], &iids), Some([selected].into()));
        assert_ne!(selected, Iid(10u128.to_be_bytes()), "a UUID is hashed like every other ID");
    }
}
