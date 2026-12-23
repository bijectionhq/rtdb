//! Reads of every place for each page operator, for the tests of a store.
//!
//! An operator that opens the places it is given needs them found first, and one that does not has to reach each row in
//! another way ([`PageOperator::opens_found_places`]). No type says that it does. So each operator has a read here, and a
//! store compares its answer with the answer of the same read at named places. The list and a match over all operators are
//! one text, so a new operator does not compile without a read.

use super::{OrderedQuery, PageOperator, query_unit};
use crate::{
    filter::{Column, Compare, Filter, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value},
    query::{Measure, Projection, Query, Shape},
};
use rtdb_value::labels::RowAccess;
use std::collections::BTreeSet;

/// The unit that each row of the table has to carry.
pub const UNIT: &[u8] = b"unit/all";

pub struct Case {
    /// The operator that the read is for.
    pub operator: &'static str,
    /// The operator that the read gets.
    pub selected: Option<&'static str>,
    pub query: Query,
}

macro_rules! cases {
    ($($pattern:pat => [$(($filter:expr, $shape:expr)),+],)+) => {
        fn name(operator: &PageOperator<'_>) -> &'static str {
            match operator { $($pattern => stringify!($pattern),)+ }
        }

        fn reads() -> Vec<(&'static str, Option<Filter>, Shape)> {
            vec![$($((stringify!($pattern), $filter, $shape),)+)+]
        }
    };
}

cases! {
    PageOperator::Describe => [(None, Shape::Describe)],
    PageOperator::PrimaryRows => [(None, Shape::PrimaryRows {
        project: Projection::All, limit: 10, after: None, resume_empty_window: false, include_system_from: false,
    })],
    PageOperator::Units(_) => [(
        Some(Filter::Contains { column: Column::Units, value: Value::Binary(UNIT.to_vec()) }),
        Shape::UnitRows { project: Projection::All, limit: 10, after: None }
    )],
    PageOperator::FirstExpiry { .. } => [(None, Shape::FirstExpiry { after: 0, through: None })],
    PageOperator::Ordered(OrderedQuery::Rows(_)) => [(None, Shape::Rows {
        project: Projection::All, order: vec![OrderKey { column: field("n"), descending: false }], limit: 10, after: None,
    })],
    PageOperator::Ordered(OrderedQuery::Aggregate(_)) => [
        (None, Shape::CompleteCount),
        (Some(Filter::Compare { column: field("n"), op: Compare::Gt, value: Value::Int64(0) }), Shape::CompleteCount)
    ],
    PageOperator::Section => [
        (None, Shape::Text { index: "text".into(), query: "fox".into(), project: Projection::All, limit: 10, after: None }),
        (None, Shape::Total { index: "total".into(), group: Vec::new(), frame: None })
    ],
    PageOperator::Scalar => [(None, Shape::Aggregate { group_by: vec!["unindexed".into()], measures: vec![Measure::Count] })],
}

fn field(name: &str) -> Column { Column::Field(name.into()) }

/// A table with the columns `body` (text), `n` and `unindexed` (integers above zero), whose rows expire.
pub fn definition(table: TableName) -> TableDef {
    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: false, backfill: None };
    let index = |name: &str, kind| IndexDef { name: name.into(), kind };
    TableDef {
        table,
        columns: vec![column("body", ColumnType::Utf8), column("n", ColumnType::Int64), column("unindexed", ColumnType::Int64)],
        indexes: vec![
            index("text", IndexKind::Text { column: "body".into(), analyzer: Default::default(), filter_fields: Vec::new() }),
            index("by_n", IndexKind::Ordered { columns: vec!["n".into()] }),
            index("total", IndexKind::Total {
                group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: None,
            }),
        ],
        valid_mode: false.into(), expires: true, place_by: None, domain: None,
    }
}

/// The reads of every place of the table that [`definition`] defines.
pub fn cases(def: &TableDef) -> Vec<Case> {
    reads().into_iter().map(|(operator, filter, shape)| {
        let query = Query {
            predicate: Predicate {
                table: def.table.clone(), places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All, filter,
            },
            shape, staged: Default::default(), section_after: None,
        };
        let unit = query_unit(&query);
        let selected = PageOperator::select(&query, def, None, RowAccess::All, unit.as_deref()).ok().map(|operator| name(&operator));
        Case { operator, selected, query }
    }).collect()
}
