use rtdb_typed_model::{filter::Predicate, query::Shape};
use rtdb_schema::model::{TableDef, Value};

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::{filter::ValidSelect, view::{ViewDef, ViewKind}};
    use rtdb_schema::model::{ColumnDef, ColumnType, TableName};
    use crate::sections::index_seek as seek;

    fn view(kind: ViewKind) -> ViewDef { ViewDef { name: "kept".into(), scope: vec!["shop".into()], kind } }
    fn distinct() -> ViewDef { view(ViewKind::Distinct { columns: vec!["color".into()] }) }
    fn top(descending: bool) -> ViewDef { view(ViewKind::TopK { order: vec!["price".into()], descending, limit: 3 }) }
    fn sum() -> ViewDef { view(ViewKind::Sum { columns: vec!["price".into()] }) }

    fn sales(view: &ViewDef) -> TableDef {
        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "sales").unwrap(),
            columns: vec![column("shop", ColumnType::Utf8), column("color", ColumnType::Utf8), column("price", ColumnType::Int64)],
            indexes: vec![view.index()], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    fn selected() -> Predicate {
        Predicate {
            table: TableName::new("app", "sales").unwrap(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        }
    }

    #[test]
    fn a_table_with_the_index_of_a_view_answers_it_from_that_index() {
        for scope in [Value::Utf8("north".into()), Value::Null] {
            for view in [distinct(), top(true), top(false), sum()] {
                let def = sales(&view);
                def.validate().unwrap();
                assert!(view.is_kept_by(&def));
                let query = view.query(selected(), std::slice::from_ref(&scope)).unwrap();
                query.check(&def).unwrap();
                match &query.shape {
                    Shape::Rows { order, .. } => {
                        let page = seek::ordered_page(&def, &query.predicate, order, None).expect("the view orders the rows");
                        assert_eq!((page.index.as_str(), page.predicate_in_ranges()), ("kept", true));
                    }
                    Shape::CompleteGroups { .. } => {
                        let plan = seek::aggregate_index(&def, &query).expect("the view covers the groups");
                        assert_eq!((plan.name, plan.predicate_in_ranges), ("kept", true));
                    }
                    Shape::Total { index, group, .. } => assert_eq!((index.as_str(), group.as_slice()), ("kept", std::slice::from_ref(&scope))),
                    other => panic!("{other:?}"),
                }
            }
        }
    }
}
