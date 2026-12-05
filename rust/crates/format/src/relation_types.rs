use rtdb_value::{logical::LogicalType, ordered::StructFields};

pub fn absent_type(types: &StructFields<LogicalType>) -> LogicalType {
    LogicalType::absent_contribution(types.values().any(|ty| *ty != LogicalType::Nothing))
}

pub fn merge_column_types(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let left_absent = absent_type(left);
    let right_absent = absent_type(right);
    left.keys().chain(right.keys()).map(|name| {
        (name.clone(), left.get(name).unwrap_or(&left_absent).join(right.get(name).unwrap_or(&right_absent)))
    }).collect()
}

/// Joins declared column types into row-derived types; a declaration is not a row, so it adds no absence.
pub fn declare_column_types(rows: &StructFields<LogicalType>, declared: &StructFields<LogicalType>) -> StructFields<LogicalType> {
    let absent = absent_type(rows);
    let mut types = rows.clone();
    for (name, ty) in declared {
        let joined = types.get(name).unwrap_or(&absent).join(ty);
        types.insert(name.clone(), joined);
    }
    types
}

pub fn add_declarations(
    into: &mut StructFields<LogicalType>, declarations: &StructFields<LogicalType>,
) {
    for (name, ty) in declarations {
        let merged = into.get(name).map_or_else(|| ty.clone(), |old| old.join(ty));
        into.insert(name.clone(), merged);
    }
}
