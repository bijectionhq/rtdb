//! What the equalities of a condition imply: columns that are equal are equal to the same constants.
//!
//! Verus area `equal_columns` proves the classes, and `implied_constants` which columns a constant then holds for.

use std::collections::BTreeMap;
use rtdb_value::logical::{LogicalType, ScalarType};
use crate::{BinaryOp, ColumnId, Expr, JoinKind, Relation, RelationNode, Schema, equal_columns, implied_constants::implied};

fn exact_equality_type(ty: &LogicalType) -> Option<ScalarType> {
    let ty = match ty { LogicalType::Maybe(inner) => inner, ty => ty };
    match ty {
        LogicalType::Scalar(ty @ (ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32
            | ScalarType::I64 | ScalarType::Utf8 | ScalarType::Uuid)) => Some(ty.clone()),
        _ => None,
    }
}

pub(super) fn constant_equality(expr: &Expr) -> Option<(ColumnId, &Expr)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = expr else { return None; };
    let (column, constant) = if matches!(left.as_ref(), Expr::Column { .. }) {
        (left.as_ref(), right.as_ref())
    } else {
        (right.as_ref(), left.as_ref())
    };
    let Expr::Column { id, data_type } = column else { return None; };
    let ty = exact_equality_type(data_type)?;
    let constant_type = match constant {
        Expr::Literal(value) => exact_equality_type(&value.logical_type()),
        Expr::Parameter { data_type, .. } => exact_equality_type(data_type),
        _ => return None,
    };
    (constant_type == Some(ty)).then_some((*id, constant))
}

/// The class of each column whose declared equality is transitive without a coercion. Empty without an equation.
#[derive(Default)]
pub(crate) struct EqualityClasses(BTreeMap<ColumnId, usize>);

impl EqualityClasses {
    pub(crate) fn new<'a>(atoms: impl IntoIterator<Item = &'a Expr>, schema: &Schema) -> Self {
        let equations: Vec<_> = atoms.into_iter().filter_map(|atom| {
            let Expr::Binary { op: BinaryOp::Eq, left, right } = atom else { return None; };
            let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
                (left.as_ref(), right.as_ref()) else { return None; };
            if exact_equality_type(a_type)? != exact_equality_type(b_type)? { return None; }
            let position = |id: &ColumnId, data_type: &LogicalType| {
                schema.position(*id).filter(|at| schema.fields().get(*at).is_some_and(|field| field.data_type == *data_type))
            };
            Some((position(a, a_type)?, position(b, b_type)?))
        }).collect();
        if equations.is_empty() { return Self::default(); }
        let labels = equal_columns::classes(schema.fields().len(), &equations);
        Self(schema.fields().iter().zip(labels).map(|(field, label)| (field.id, label)).collect())
    }

    pub(super) fn class(&self, id: ColumnId) -> Option<usize> { self.0.get(&id).copied() }

    /// Whether `condition` equates two different columns of one class. `c = c` drops the rows whose `c` is null, which no
    /// equation of other columns does, and every column has a class once there is an equation.
    pub(super) fn imply(&self, condition: &Expr) -> bool {
        let Expr::Binary { op: BinaryOp::Eq, left, right } = condition else { return false };
        let (Expr::Column { id: a, .. }, Expr::Column { id: b, .. }) = (left.as_ref(), right.as_ref()) else { return false };
        a != b && self.class(*a).is_some_and(|class| self.class(*b) == Some(class))
    }

    pub(crate) fn connection(&self, left: &Schema, right: &Schema) -> Option<Expr> {
        if self.0.is_empty() { return None; }
        let classes: BTreeMap<_, _> = left.fields().iter().filter_map(|field| Some((self.class(field.id)?, field))).collect();
        right.fields().iter().find_map(|field| {
            let other = classes.get(&self.class(field.id)?)?;
            Some(Expr::binary(BinaryOp::Eq, other.expression(), field.expression()))
        })
    }
}

/// The equalities with a constant that follow from `atoms` and are none of them.
pub(super) fn equality_constants(atoms: &[Expr], schema: &Schema) -> Vec<Expr> {
    let classes = EqualityClasses::new(atoms, schema);
    let labels: Option<Vec<_>> = schema.fields().iter().map(|field| classes.class(field.id)).collect();
    // Without an equation no column has a class.
    let Some(labels) = labels else { return Vec::new() };
    let known: Vec<_> = atoms.iter().filter_map(constant_equality)
        .filter_map(|(id, constant)| Some((schema.position(id)?, constant))).collect();
    let columns: Vec<_> = known.iter().map(|(column, _)| *column).collect();
    let mut derived = Vec::new();
    for (column, by) in implied(&labels, &columns) {
        let (Some(field), Some((_, constant))) = (schema.fields().get(column), known.get(by)) else { continue };
        if known.contains(&(column, *constant)) { continue; }
        let predicate = Expr::binary(BinaryOp::Eq, field.expression(), (*constant).clone());
        if !derived.contains(&predicate) { derived.push(predicate); }
    }
    derived
}

/// Exact constraints already enforced by the inputs of an inner join.
pub(super) fn input_equalities(relation: &Relation, known: &mut Vec<Expr>) {
    fn record(predicate: &Expr, known: &mut Vec<Expr>) {
        let mut pending = vec![predicate];
        while let Some(expr) = pending.pop() {
            if let Expr::Binary { op: BinaryOp::And, left, right } = expr {
                pending.extend([left.as_ref(), right.as_ref()]);
            } else if constant_equality(expr).is_some() && !known.contains(expr) {
                known.push(expr.clone());
            }
        }
    }

    let mut pending = vec![relation];
    while let Some(input) = pending.pop() {
        match input.node() {
            RelationNode::Scan(scan) => {
                for predicate in &scan.predicates { record(predicate, known); }
            }
            RelationNode::Filter { input, predicate } => {
                record(predicate, known);
                pending.push(input);
            }
            RelationNode::Join { kind: JoinKind::Inner | JoinKind::Cross, left, right, condition } => {
                if let Some(condition) = condition { record(condition, known); }
                pending.extend([left.as_ref(), right.as_ref()]);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Field;

    #[test]
    fn a_column_that_equals_itself_is_not_implied() {
        let field = |id: u32| Field {
            id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64).maybe(),
        };
        let fields = [field(0), field(1), field(2), field(3)];
        let equal = |a: usize, b: usize| Expr::binary(BinaryOp::Eq, fields[a].expression(), fields[b].expression());
        let atoms = [equal(0, 1), equal(1, 2)];
        let classes = EqualityClasses::new(&atoms, &Schema::new(fields.to_vec()).unwrap());
        assert!(classes.imply(&equal(0, 2)));
        assert!(!classes.imply(&equal(0, 3)));
        assert!(!classes.imply(&equal(3, 3)));
    }
}
