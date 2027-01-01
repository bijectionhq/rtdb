//! What the equalities of a condition imply: columns that are equal are equal to the same constants.
//!
//! Verus area `equal_columns` proves the classes, and `implied_constants` which columns a constant then holds for.

use std::collections::BTreeMap;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use crate::{BinaryOp, ColumnId, Expr, Relation, RelationNode, Schema, equal_columns, implied_constants::implied};
use crate::{filter_carry::{JoinTerm, join_term}, join_push::inherits_equalities};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equality_step;

fn exact_equality_type(ty: &LogicalType) -> Option<ScalarType> {
    let ty = match ty { LogicalType::Maybe(inner) => inner, ty => ty };
    match ty {
        LogicalType::Scalar(ty) if equality_step::exact_scalar(ty) => Some(ty.clone()),
        _ => None,
    }
}

pub(super) fn constant_equality(expr: &Expr) -> Option<(ColumnId, &Expr)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = expr else { return None; };
    let left_is_column = matches!(left.as_ref(), Expr::Column { .. });
    let (column, constant) = equality_step::column_first(left_is_column, left.as_ref(), right.as_ref());
    let Expr::Column { id, data_type } = column else { return None; };
    let ty = exact_equality_type(data_type)?;
    let constant_type = exact_constant_type(constant);
    (constant_type == Some(ty)).then_some((*id, constant))
}

/// The position of a column that `schema` holds under the very type that an equation names.
fn typed_position(schema: &Schema, id: ColumnId, data_type: &LogicalType) -> Option<usize> {
    let at = schema.position(id);
    let same_type = at.and_then(|at| schema.fields().get(at)).is_some_and(|field| field.data_type == *data_type);
    equality_step::typed_position(at, same_type)
}

/// The two positions that `atom` equates without a coercion.
fn equation(atom: &Expr, schema: &Schema) -> Option<(usize, usize)> {
    let Expr::Binary { op: BinaryOp::Eq, left, right } = atom else { return None; };
    let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
        (left.as_ref(), right.as_ref()) else { return None; };
    if exact_equality_type(a_type)? != exact_equality_type(b_type)? { return None; }
    equality_step::equation(typed_position(schema, *a, a_type), typed_position(schema, *b, b_type))
}

/// The class of each column whose declared equality is transitive without a coercion. Empty without an equation.
#[derive(Default)]
pub(crate) struct EqualityClasses(BTreeMap<ColumnId, usize>);

impl EqualityClasses {
    pub(crate) fn new<'a>(atoms: impl IntoIterator<Item = &'a Expr>, schema: &Schema) -> Self {
        let equations: Vec<_> = atoms.into_iter().filter_map(|atom| equation(atom, schema)).collect();
        if !equality_step::has_classes(equations.len()) { return Self::default(); }
        let labels = equal_columns::classes(schema.fields().len(), &equations);
        Self(schema.fields().iter().zip(labels).map(|(field, label)| (field.id, label)).collect())
    }

    pub(super) fn class(&self, id: ColumnId) -> Option<usize> { self.0.get(&id).copied() }

    /// Whether `condition` equates two different columns of one class. `c = c` drops the rows whose `c` is null, which no
    /// equation of other columns does, and every column has a class once there is an equation.
    pub(super) fn imply(&self, condition: &Expr) -> bool {
        let Expr::Binary { op: BinaryOp::Eq, left, right } = condition else { return false };
        let (Expr::Column { id: a, .. }, Expr::Column { id: b, .. }) = (left.as_ref(), right.as_ref()) else { return false };
        equality_step::implies(a == b, equality_step::same_class(self.class(*a), self.class(*b)))
    }

    /// Index the current intermediate once, only if a candidate needs an implied equality.
    pub(crate) fn connections<'a>(&'a self, left: &'a Schema) -> impl FnMut(&Schema) -> Option<Expr> + 'a {
        let mut indexed = None;
        move |right: &Schema| {
            if !equality_step::has_classes(self.0.len()) { return None; }
            let classes = indexed.get_or_insert_with(|| {
                left.fields().iter().filter_map(|field| Some((self.class(field.id)?, field))).collect::<BTreeMap<_, _>>()
            });
            right.fields().iter().find_map(|field| {
                let other = classes.get(&self.class(field.id)?)?;
                Some(Expr::binary(BinaryOp::Eq, other.expression(), field.expression()))
            })
        }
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
    derived_tests(schema, &labels, &known)
}

fn derived_tests(schema: &Schema, labels: &[usize], known: &[(usize, &Expr)]) -> Vec<Expr> {
    let columns: Vec<_> = known.iter().map(|(column, _)| *column).collect();
    let mut derived = Vec::new();
    for (column, by) in implied(labels, &columns) {
        let (Some(field), Some((_, constant))) = (schema.fields().get(column), known.get(by)) else { continue };
        let predicate = Expr::binary(BinaryOp::Eq, field.expression(), (*constant).clone());
        derived.extend(equality_step::fresh_test(known.contains(&(column, *constant)), derived.contains(&predicate), predicate));
    }
    derived
}

/// Exact constraints already enforced by the inputs of an inner join.
pub(super) fn input_equalities(relation: &Relation, known: &mut Vec<Expr>) {
    let mut pending = vec![relation];
    while let Some(input) = pending.pop() {
        if let RelationNode::Scan(scan) = input.node() {
            scan.predicates.iter().for_each(|predicate| record(predicate, known));
        } else {
            collect_input_tests(input, known, &mut pending);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Field;

    #[test]
    fn a_reversed_parameter_must_have_the_same_exact_scalar_type() {
        let comparison = |column, parameter| Expr::binary(
            BinaryOp::Eq,
            Expr::Parameter { index: 0, data_type: LogicalType::Scalar(parameter) },
            Expr::Column { id: ColumnId(4), data_type: LogicalType::Scalar(column).maybe() },
        );
        let exact = comparison(ScalarType::I64, ScalarType::I64);
        assert!(matches!(constant_equality(&exact), Some((ColumnId(4), Expr::Parameter { index: 0, .. }))));
        assert!(constant_equality(&comparison(ScalarType::I64, ScalarType::I32)).is_none());
        assert!(constant_equality(&comparison(ScalarType::F64, ScalarType::F64)).is_none());
        assert!(constant_equality(&comparison(ScalarType::Uuid, ScalarType::Uuid)).is_some());
    }

    #[test]
    fn a_class_connects_distinct_columns_across_candidates_and_never_implies_self_equality() {
        let field = |id: u32| Field {
            id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64).maybe(),
        };
        let fields = [field(0), field(1), field(2), field(3)];
        let equal = |a: usize, b: usize| Expr::binary(BinaryOp::Eq, fields[a].expression(), fields[b].expression());
        let atoms = [equal(0, 1), equal(1, 2)];
        let classes = EqualityClasses::new(&atoms, &Schema::new(fields.to_vec()).unwrap());
        assert!(classes.imply(&equal(0, 2)));
        assert!(!classes.imply(&equal(0, 0)));
        assert!(!classes.imply(&equal(0, 3)));
        assert!(!classes.imply(&equal(3, 3)));
        let schema = |ids: &[usize]| Schema::new(ids.iter().map(|&id| fields[id].clone()).collect()).unwrap();
        let left = schema(&[0]);
        let mut connect = classes.connections(&left);
        assert_eq!(connect(&schema(&[3])), None);
        assert_eq!(connect(&schema(&[3, 2])), Some(equal(0, 2)));
        assert_eq!(connect(&schema(&[2])), Some(equal(0, 2)));
    }
}

fn exact_constant_type(constant: &Expr) -> Option<ScalarType> {
    match constant {
        Expr::Literal(value) => exact_equality_type(&value.logical_type()),
        Expr::Parameter { data_type, .. } => exact_equality_type(data_type),
        _ => None,
    }
}

fn record(predicate: &Expr, known: &mut Vec<Expr>) {
    let mut pending = vec![predicate];
    while let Some(expr) = pending.pop() {
        match equality_term(expr) {
            JoinTerm::Both(a, b) => pending.extend([a, b]),
            JoinTerm::Equality(_) => {
                let test = equality_step::constant_test(constant_equality(expr).is_some(), known.contains(expr), expr);
                known.extend(test.cloned());
            }
            JoinTerm::Other => {}
        }
    }
}

fn equality_term(expr: &Expr) -> JoinTerm<&Expr> {
    match expr {
        Expr::Binary { op, left, right } => join_term(*op, left.as_ref(), right.as_ref()),
        _ => JoinTerm::Other,
    }
}

fn collect_input_tests<'a>(input: &'a Relation, known: &mut Vec<Expr>, pending: &mut Vec<&'a Relation>) {
    match input.node() {
        RelationNode::Filter { input, predicate } => {
            record(predicate, known);
            pending.push(input);
        }
        RelationNode::Join { kind, left, right, condition } if inherits_equalities(*kind) => {
            condition.iter().for_each(|test| record(test, known));
            pending.extend([left.as_ref(), right.as_ref()]);
        }
        _ => {}
    }
}
