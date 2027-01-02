use rtdb_storage_encoding::{logical::LogicalType, ordered::StructFields, value::Value};

#[path = "relation_types_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relation_types_step;
use relation_types_step as step;

/// What a column that a later definition added to a typed table shows in the versions written before that definition.
#[derive(Clone, Debug, PartialEq)]
pub struct Backfill {
    /// The stored cell of the backfill. Never null.
    pub value: Value,
    /// The log position of the definition. A version written below it shows `value`.
    pub added: u64,
    /// Whether the definition forbids null, so that a version without the cell is one written before it.
    pub required: bool,
}

impl Backfill {
    /// Whether a version of the definition's table, written at `written`, shows the backfill for its stored `cell`. A
    /// version that names no position predates every definition.
    pub fn stands_for(&self, cell: Option<&Value>, written: Option<u64>) -> bool {
        let null = cell.map(|cell| matches!(cell, Value::Null | Value::Undefined));
        step::is_filled(self.required, null, written, self.added)
    }
}

#[test]
fn a_backfill_stands_for_a_missing_required_cell_and_for_every_cell_of_an_older_version() {
    let backfill = |required| Backfill { value: Value::I64(7), added: 5, required };
    for (required, cell, written, stands) in [
        (true, None, Some(4), true), (true, Some(Value::I64(1)), Some(5), false),
        (true, Some(Value::Null), Some(5), true), (true, Some(Value::Undefined), Some(6), true),
        (true, Some(Value::I64(1)), None, false), (false, Some(Value::I64(1)), Some(4), true),
        (false, Some(Value::Undefined), Some(5), false),
        (false, None, Some(4), true), (false, None, None, true), (false, None, Some(5), false), (false, Some(Value::Null), Some(6), false),
    ] {
        assert_eq!(backfill(required).stands_for(cell.as_ref(), written), stands, "{required} {cell:?} {written:?}");
    }
}

pub fn absent_type(types: &StructFields<LogicalType>) -> LogicalType {
    LogicalType::absent_contribution(types.values().any(|ty| *ty != LogicalType::Nothing))
}

/// Preserve the first appearance of each name, joining each type pair only once.
pub fn merge_column_types(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    if left.len() == right.len() && left.keys().eq(right.keys()) {
        return left.iter().zip(right.values()).map(|((name, ty), other)| (name.clone(), ty.join(other))).collect();
    }
    let left_absent = absent_type(left);
    let right_absent = absent_type(right);
    let shared = left.keys().filter(|name| right.contains_key(*name)).count();
    let mut joined = StructFields::with_capacity(left.len().saturating_add(right.len() - shared));
    for (name, ty) in left {
        joined.insert(name.clone(), ty.join(step::given(right.get(name), &right_absent)));
    }
    if shared < right.len() {
        for (name, ty) in right {
            if shared == 0 || !left.contains_key(name) {
                joined.insert(name.clone(), left_absent.join(ty));
            }
        }
    }
    joined
}

/// Joins declared column types into row-derived types; a declaration is not a row, so it adds no absence.
pub fn declare_column_types(rows: &StructFields<LogicalType>, declared: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    declare_column_types_into(rows.clone(), declared)
}

/// Joins declared column types into owned row-derived types in place, avoiding an intermediate clone.
pub fn declare_column_types_into(mut types: StructFields<LogicalType>, declared: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let absent = absent_type(&types);
    for (name, ty) in declared {
        let joined = step::given(types.get(name), &absent).join(ty);
        if let Some(held) = types.get_mut(name) {
            *held = joined;
        } else {
            types.insert(name.clone(), joined);
        }
    }
    types
}

pub fn add_declarations(
    into: &mut StructFields<LogicalType>, declarations: &StructFields<LogicalType>,
) {
    for (name, ty) in declarations {
        let merged = step::merge_declaration(into.get(name), ty, LogicalType::join);
        into.insert(name.clone(), merged);
    }
}

#[test]
fn merging_columns_keeps_the_first_names_and_leg_order_and_appends_only_new_names() {
    use rtdb_storage_encoding::logical::ScalarType;

    let first = LogicalType::Scalar(ScalarType::I64);
    let next = LogicalType::Scalar(ScalarType::Utf8);
    let left = StructFields::from([("z".into(), first.clone()), ("a".into(), next.clone())]);
    let right = StructFields::from([("z".into(), next.clone()), ("a".into(), first.clone())]);
    let both = merge_column_types(&left, &right);
    assert_eq!(both.keys().map(String::as_str).collect::<Vec<_>>(), ["z", "a"]);
    assert_eq!(both["z"].legs().into_iter().collect::<Vec<_>>(), [first.clone(), next.clone()]);
    assert_eq!(both["a"].legs().into_iter().collect::<Vec<_>>(), [next.clone(), first.clone()]);

    let other = StructFields::from([("b".into(), next.clone()), ("z".into(), next.clone())]);
    let mixed = merge_column_types(&left, &other);
    assert_eq!(mixed.keys().map(String::as_str).collect::<Vec<_>>(), ["z", "a", "b"]);
    assert_eq!(mixed["z"].legs().into_iter().collect::<Vec<_>>(), [first, next.clone()]);
    assert_eq!(mixed["a"], next.clone().maybe());
    assert_eq!(mixed["b"], next.maybe());
}

#[test]
fn merging_disjoint_columns_only_adds_nullability_for_sides_with_rows() {
    use rtdb_storage_encoding::logical::ScalarType;

    let number = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let left = StructFields::from([("z".into(), number.clone())]);
    let right = StructFields::from([("a".into(), text.clone()), ("b".into(), LogicalType::Nothing)]);
    let joined = merge_column_types(&left, &right);
    assert_eq!(joined.keys().map(String::as_str).collect::<Vec<_>>(), ["z", "a", "b"]);
    assert_eq!(joined["z"], number.clone().maybe());
    assert_eq!(joined["a"], text.maybe());
    assert_eq!(joined["b"], LogicalType::Null);
    let empty = StructFields::from([("b".into(), LogicalType::Nothing)]);
    assert_eq!(merge_column_types(&left, &empty)["z"], number);
    assert_eq!(merge_column_types(&empty, &left)["z"], number);
}

#[test]
fn declarations_preserve_new_encodings_and_join_existing_types_in_order() {
    use rtdb_storage_encoding::logical::{RunEndWidth, ScalarType};

    let first = LogicalType::Scalar(ScalarType::I64);
    let next = LogicalType::Scalar(ScalarType::Utf8);
    let encoded = LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(first.clone()) };
    let mut held = StructFields::from([("shared".into(), first.clone())]);
    let declarations = StructFields::from([("new".into(), encoded.clone()), ("shared".into(), next.clone())]);

    add_declarations(&mut held, &declarations);

    assert_eq!(held.get("new"), Some(&encoded));
    assert_eq!(held["shared"].legs().into_iter().collect::<Vec<_>>(), [first, next]);
    assert_eq!(held.keys().map(String::as_str).collect::<Vec<_>>(), ["shared", "new"]);
}
