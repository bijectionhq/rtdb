//! A sum, a set of distinct values or a top k that an index of its table keeps, for each scope of the table.
//!
//! [`ViewDef::index`] is what the table has to declare. The database derives that index from every commit, in the commit, so a
//! view is as durable as the rows, stands at every cut that the rows stand at, and is rebuilt by nobody after a restart.
//! [`ViewDef::query`] reads the view of one scope, and [`ViewDef::content`] says what the answer holds.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view_step;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use view_step::{Fault, Misread};
use crate::{
    errors::INVALID_PREDICATE,
    filter::{Column, Compare, Filter, OrderKey, Predicate},
    model::{IndexDef, IndexKind, MAX_ANSWER_ROWS, TableDef, Value},
    query::{Answer, Group, Measure, Projection, Query, Shape},
};

/// One view of a table. A scope is one value for each of the columns `scope`, at the places that a read names.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ViewDef {
    /// The name of the index that keeps the view.
    pub name: String,
    /// The columns whose values tell the scopes apart. None of them makes each place one scope.
    pub scope: Vec<String>,
    pub kind: ViewKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ViewKind {
    /// How many rows the scope has, and the sum of each of these columns.
    Sum { columns: Vec<String> },
    /// The different values that these columns have together, and how many rows have each.
    Distinct { columns: Vec<String> },
    /// The first rows by these columns, and then by the id in the same direction.
    TopK { order: Vec<String>, descending: bool, limit: u32 },
}

/// What a view holds for one scope.
#[derive(Clone, Debug, PartialEq)]
pub enum ViewContent<R> {
    /// The sums go by the columns of the view, each in units of the last digit that its column keeps.
    Sums { rows: u64, sums: Vec<i128> },
    Distinct(Vec<DistinctValue>),
    /// The best row first.
    Top(Vec<R>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DistinctValue {
    pub values: Vec<Value>,
    pub rows: u64,
}

fn invalid(detail: impl Into<String>) -> Anomaly { Anomaly::from_code(INVALID_PREDICATE, detail.into()) }

impl ViewDef {
    /// The columns beside those of the scope.
    fn columns(&self) -> &[String] {
        match &self.kind {
            ViewKind::Sum { columns } | ViewKind::Distinct { columns } | ViewKind::TopK { order: columns, .. } => columns,
        }
    }

    fn keyed(&self) -> Vec<String> { self.scope.iter().chain(self.columns()).cloned().collect() }

    /// Refuses a view that no table could keep. Whether the columns of a table fit is judged with its definition.
    pub fn check(&self) -> Result<()> {
        match view_step::judged(self.columns().len(), self.names_scope_again(), self.limit(), MAX_ANSWER_ROWS) {
            None => Ok(()),
            Some(Fault::NoColumn) => Err(invalid(format!("View {} names no column to keep", self.name))),
            Some(Fault::ScopeAgain) => Err(invalid(format!("View {} names a column of its scope again", self.name))),
            Some(Fault::Limit) => Err(invalid(format!("View {} keeps 1 to {MAX_ANSWER_ROWS} rows", self.name))),
        }
    }

    fn is_total(&self) -> bool { matches!(self.kind, ViewKind::Sum { .. }) }

    /// The rows that a top k keeps.
    fn limit(&self) -> Option<u32> {
        match self.kind {
            ViewKind::TopK { limit, .. } => Some(limit),
            ViewKind::Sum { .. } | ViewKind::Distinct { .. } => None,
        }
    }

    /// A sum may be of a column of its scope, but a key names each column once.
    fn names_scope_again(&self) -> bool { !self.is_total() && self.columns().iter().any(|column| self.scope.contains(column)) }

    /// The index that keeps the view.
    pub fn index(&self) -> IndexDef {
        let kind = match &self.kind {
            ViewKind::Sum { columns } => IndexKind::Total {
                group_by: self.scope.clone(), sums: columns.clone(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: None,
            },
            ViewKind::Distinct { .. } | ViewKind::TopK { .. } => IndexKind::Ordered { columns: self.keyed() },
        };
        IndexDef { name: self.name.clone(), kind }
    }

    /// Whether `def` keeps this view. An index of the same name that keeps something else does not.
    pub fn is_kept_by(&self, def: &TableDef) -> bool { def.index(&self.name) == Some(&self.index()) }

    /// The query for one scope: `selected` names the table, the places and the valid time, and `scope` has a value for each
    /// column of the scope.
    pub fn query(&self, selected: Predicate, scope: &[Value]) -> Result<Query> {
        self.check()?;
        match view_step::misread(scope.len(), self.scope.len(), selected.filter.is_some()) {
            None => {}
            Some(Misread::Scope) => return Err(invalid(format!("View {} has {} columns in its scope", self.name, self.scope.len()))),
            Some(Misread::Filtered) => return Err(invalid("A view is read by its scope and takes no filter")),
        }
        // A total is found by its group, and the others by the leading columns of their key.
        let filter = view_step::is_narrowed(self.is_total(), scope.len()).then(|| self.filter(scope));
        Ok(Query { predicate: Predicate { filter, ..selected }, shape: self.shape(scope), staged: Default::default(), section_after: None })
    }

    fn shape(&self, scope: &[Value]) -> Shape {
        match &self.kind {
            ViewKind::Sum { .. } => Shape::Total { index: self.name.clone(), group: scope.to_vec(), frame: None },
            ViewKind::Distinct { columns } => Shape::CompleteGroups { group_by: columns.clone(), measures: vec![Measure::Count] },
            ViewKind::TopK { order, descending, limit } => {
                let keys = order.iter().cloned().map(Column::Field).chain([Column::Id]);
                Shape::Rows {
                    project: Projection::All, order: keys.map(|column| OrderKey { column, descending: *descending }).collect(),
                    limit: *limit, after: None,
                }
            }
        }
    }

    fn filter(&self, scope: &[Value]) -> Filter {
        Filter::And(self.scope.iter().cloned().map(Column::Field).zip(scope).map(|(column, value)| {
            if value.is_null() { Filter::IsNull(column) } else { Filter::Compare { column, op: Compare::Eq, value: value.clone() } }
        }).collect())
    }

    /// What `answer` holds, or `None` for an answer of another query.
    pub fn content<R, C, D>(&self, answer: Answer<R, C, D>) -> Option<ViewContent<R>> {
        match (&self.kind, answer) {
            (ViewKind::Sum { columns }, Answer::Total { count, sums }) if view_step::has_each_sum(sums.len(), columns.len()) =>
                Some(ViewContent::Sums { rows: count, sums }),
            (ViewKind::Distinct { columns }, Answer::Groups(groups)) =>
                groups.into_iter().map(|group| distinct(group, columns.len())).collect::<Option<_>>().map(ViewContent::Distinct),
            (ViewKind::TopK { limit, .. }, Answer::Rows { rows, .. } | Answer::SectionRows { rows, .. }) if view_step::is_top(rows.len(), *limit) =>
                Some(ViewContent::Top(rows)),
            _ => None,
        }
    }
}

fn distinct(group: Group, width: usize) -> Option<DistinctValue> {
    let Group { key, measures } = group;
    match measures.as_slice() {
        [Value::Int64(rows)] => view_step::counted(*rows, key.len(), width).map(|rows| DistinctValue { values: key, rows }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::ValidSelect, model::{ColumnDef, ColumnType, TableName}, seek};

    fn view(kind: ViewKind) -> ViewDef { ViewDef { name: "kept".into(), scope: vec!["shop".into()], kind } }
    fn distinct() -> ViewDef { view(ViewKind::Distinct { columns: vec!["color".into()] }) }
    fn top(descending: bool) -> ViewDef { view(ViewKind::TopK { order: vec!["price".into()], descending, limit: 3 }) }
    fn sum() -> ViewDef { view(ViewKind::Sum { columns: vec!["price".into()] }) }

    fn sales(view: &ViewDef) -> TableDef {
        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "sales").unwrap(),
            columns: vec![column("shop", ColumnType::Utf8), column("color", ColumnType::Utf8), column("price", ColumnType::Int64)],
            indexes: vec![view.index()], valid_mode: false.into(), expires: false, place_by: None,
        }
    }

    fn selected() -> Predicate {
        Predicate {
            table: TableName::new("app", "sales").unwrap(), places: [b"one".to_vec()].into(), families: Default::default(),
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
                        let plan = seek::aggregate_index(&def, &query, None).expect("the view covers the groups");
                        assert_eq!((plan.name, plan.predicate_in_ranges), ("kept", true));
                    }
                    Shape::Total { index, group, .. } => assert_eq!((index.as_str(), group.as_slice()), ("kept", std::slice::from_ref(&scope))),
                    other => panic!("{other:?}"),
                }
            }
        }
    }

    #[test]
    fn an_index_of_the_same_name_that_keeps_something_else_is_not_the_view() {
        assert!(!distinct().is_kept_by(&sales(&top(true))));
        assert!(!sum().is_kept_by(&sales(&distinct())));
    }

    #[test]
    fn a_view_that_no_table_could_keep_is_refused() {
        let no_column = view(ViewKind::Sum { columns: vec![] });
        let scoped_twice = view(ViewKind::Distinct { columns: vec!["shop".into()] });
        let endless = view(ViewKind::TopK { order: vec!["price".into()], descending: true, limit: 0 });
        for refused in [no_column, scoped_twice, endless] {
            assert!(refused.check().unwrap_err().is(&INVALID_PREDICATE.kind));
        }
        assert!(sum().query(selected(), &[]).is_err());
        assert!(sum().query(Predicate { filter: Some(Filter::IsNull(Column::Id)), ..selected() }, &[Value::Null]).is_err());
    }

    #[test]
    fn an_answer_is_read_only_as_the_view_that_was_asked() {
        type Told = Answer<u8, (), ()>;
        let group = |rows| Told::Groups(vec![Group { key: vec![Value::Utf8("red".into())], measures: vec![Value::Int64(rows)] }]);
        assert_eq!(
            distinct().content(group(2)),
            Some(ViewContent::Distinct(vec![DistinctValue { values: vec![Value::Utf8("red".into())], rows: 2 }])),
        );
        assert_eq!(distinct().content(group(-1)), None);
        assert_eq!(sum().content(Told::Total { count: 2, sums: vec![9] }), Some(ViewContent::Sums { rows: 2, sums: vec![9] }));
        assert_eq!(sum().content(Told::Total { count: 2, sums: vec![9, 9] }), None);
        assert_eq!(top(true).content(Told::Rows { rows: vec![1, 2], resume: None }), Some(ViewContent::Top(vec![1, 2])));
        assert_eq!(top(true).content(Told::Rows { rows: vec![1, 2, 3, 4], resume: None }), None);
        assert_eq!(top(true).content(Told::Count(1)), None);
    }
}
