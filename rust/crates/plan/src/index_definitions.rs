use std::sync::Arc;

use rtdb_types::{LogicalType, Result, TableRef, Value};

use crate::{BinaryOp, Binder, Catalog, Expr, Identifier, NamedExpr, Relation, Scan, TemporalFilter, UnaryOp, Unresolved, resolve_table};

#[derive(Clone, Copy)]
pub enum IndexDefinitionRead<'a> {
    Declared,
    Native { required: &'a [&'a str], by_id: bool },
}

/// The projected definition fields followed by the unmodified ID used by the definition registry.
pub fn index_definitions_relation(
    catalog: &dyn Catalog, table: &TableRef, attributes: &[&str], read: IndexDefinitionRead<'_>,
) -> Result<Arc<Relation>> {
    let table = resolve_table(catalog, &[Identifier::unquoted(&table.schema), Identifier::unquoted(&table.table)], &[])?;
    let mut binder = Binder::default();
    let native = matches!(read, IndexDefinitionRead::Native { .. });
    let columns = std::iter::once("_id").chain(attributes.iter().copied()).chain(native.then_some("index_name"))
        .map(|column| {
            let ty = table.columns.get(column)
                .ok_or_else(|| Unresolved::Missing.into_anomaly(&[Identifier::unquoted(column)]))?;
            binder.field(column, None, ty.clone())
        }).collect::<Result<Vec<_>>>()?;
    let scan = Arc::new(Relation::scan(Scan {
        table, columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
        clamp_valid_time: false, iids: None, predicates: Vec::new(), top_k: None,
        ordered_top_k: None, nullness: Default::default(), matches: Vec::new(),
    })?);
    let field = |name: &str| scan.schema().resolve(&[Identifier::unquoted(name)]);
    let id = field("_id")?.expression();
    let (name, value, input) = match read {
        IndexDefinitionRead::Declared => ("_id", id.clone(), Arc::clone(&scan)),
        IndexDefinitionRead::Native { required, by_id } => {
            let name = Expr::binary(BinaryOp::Concat, field("index_name")?.expression(), Expr::Literal(Value::Utf8("~native".into())));
            let mut tests = required.iter().map(|column| Ok(Expr::unary(UnaryOp::IsNotNull, field(*column)?.expression())))
                .collect::<Result<Vec<_>>>()?;
            if by_id {
                tests.push(Expr::binary(BinaryOp::Eq, id.clone(), binder.parameter(0, LogicalType::Null)));
            }
            let input = match tests.into_iter().reduce(|left, right| Expr::binary(BinaryOp::And, left, right)) {
                Some(predicate) => Arc::new(Arc::clone(&scan).filter(predicate)?),
                None => Arc::clone(&scan),
            };
            ("name", name, input)
        }
    };
    let mut projected = Vec::with_capacity(attributes.len() + 2);
    projected.push(NamedExpr { field: binder.field(name, None, value.data_type())?, expr: value });
    for &name in attributes {
        let expr = field(name)?.expression();
        projected.push(NamedExpr { field: binder.field(name, None, expr.data_type())?, expr });
    }
    projected.push(NamedExpr { field: binder.field("row_id", None, id.data_type())?, expr: id });
    Ok(Arc::new(input.project(projected)?))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use rtdb_types::ScalarType;

    use super::*;
    use crate::{QualifiedTable, RelationNode, TableBinding};

    struct IndexCatalog;

    impl Catalog for IndexCatalog {
        fn default_database(&self) -> &str { "xtdb" }
        fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.default_database().to_owned()]) }
        fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
            Ok(Some(TableBinding {
                name: name.clone(), oid: None,
                columns: [
                    ("_id".into(), LogicalType::Scalar(ScalarType::Utf8)),
                    ("index_name".into(), LogicalType::Scalar(ScalarType::Utf8)),
                    ("history".into(), LogicalType::Scalar(ScalarType::Bool).maybe()),
                ].into_iter().collect(),
            }))
        }
        fn tables(&self, _: &str) -> Result<Vec<TableBinding>> { Ok(Vec::new()) }
    }

    #[test]
    fn native_definition_scan_filters_the_source_id_and_projects_a_distinct_name() {
        let relation = index_definitions_relation(
            &IndexCatalog, &TableRef::new("xt", "native_search_builds"), &["history"],
            IndexDefinitionRead::Native { required: &["history"], by_id: true },
        ).unwrap();
        assert_eq!(relation.parameter_count(), 1);
        assert_eq!(relation.schema().fields().iter().map(|field| field.name.as_str()).collect::<Vec<_>>(), ["name", "history", "row_id"]);
        let RelationNode::Project { input, expressions } = relation.node() else { panic!("expected a definition projection"); };
        let Expr::Binary { op: BinaryOp::Concat, right, .. } = &expressions[0].expr else { panic!("expected a suffixed native name"); };
        assert_eq!(right.as_ref(), &Expr::Literal(Value::Utf8("~native".into())));
        let RelationNode::Filter { predicate, .. } = input.node() else { panic!("expected a definition filter"); };
        let Expr::Binary { op: BinaryOp::And, left, right } = predicate else { panic!("expected both admission predicates"); };
        assert!(matches!(left.as_ref(), Expr::Unary { op: UnaryOp::IsNotNull, .. }));
        assert!(matches!(right.as_ref(), Expr::Binary { op: BinaryOp::Eq, left, .. } if left.as_ref() == &expressions[2].expr));
    }
}
