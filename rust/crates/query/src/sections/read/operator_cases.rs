//! Reads of every place for each page operator, for the tests of a store.
//!
//! An operator that opens the places it is given needs them found first, and one that does not has to reach each row in
//! another way ([`super::opens_found_places`]). No type says that it does. So each operator has a read here, and a
//! store compares its answer with the answer of the same read at named places. The list and a match over all operators are
//! one text, so a new operator does not compile without a read.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "operator_cases_step.rs"]
mod operator_cases_step;

use rtdb_read::{
    filter::{Column, Compare, Filter, OrderKey, Predicate, ValidSelect},
    query::{Measure, Projection, Query, Shape},
    read::query_posting,
};
use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value};
use operator_cases_step::{self as step, Field, Index};
use super::{LowerPage, OrderedQuery, PageOperator};
use rtdb_domain::scope::RowAccess;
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
        fn name(operator: &PageOperator<'_, OrderedQuery<'_>>) -> &'static str {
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
        project: Projection::All, limit: step::page_limit(), after: None, include_system_from: false,
    })],
    PageOperator::SpatialFilter => [(
        Some(Filter::Spatial {
            column: "point".into(),
            area: rtdb_read::query::SpatialArea::Knn { lon: rtdb_schema::model::F64(0.0), lat: rtdb_schema::model::F64(0.0) },
        }),
        Shape::Count
    )],
    PageOperator::Units(_) => [(
        Some(Filter::Contains { column: Column::Units, value: Value::Binary(UNIT.to_vec()) }),
        Shape::UnitRows { project: Projection::All, limit: step::page_limit(), after: None }
    )],
    PageOperator::Ordered(OrderedQuery::Expiries { .. }) => [(
        Some(Filter::Compare { column: Column::Expires, op: Compare::Gt, value: Value::Timestamp(0) }),
        Shape::Rows {
            project: Projection::Expiry, order: vec![OrderKey { column: Column::Expires, descending: false }],
            limit: step::page_limit(), after: None,
        }
    )],
    PageOperator::Ordered(OrderedQuery::Rows(_)) => [(None, Shape::Rows {
        project: Projection::All, order: vec![OrderKey { column: Column::Field(column_name(step::index_column(Index::Ordered))), descending: false }], limit: step::page_limit(), after: None,
    })],
    PageOperator::Ordered(OrderedQuery::Aggregate(_)) => [
        (None, Shape::CompleteCount),
        (Some({
            let (field, lower) = step::count_predicate();
            Filter::Compare { column: Column::Field(column_name(field)), op: Compare::Gt, value: Value::Int64(lower) }
        }), Shape::CompleteCount)
    ],
    PageOperator::Section => [
        (None, Shape::Text { index: "text".into(), query: "fox".into(), project: Projection::All, limit: step::page_limit(), after: None }),
        (None, Shape::Total { index: "total".into(), group: Vec::new(), frame: None })
    ],
    PageOperator::Scalar => [(None, Shape::Aggregate { group_by: vec![column_name(step::scalar_group())], measures: vec![Measure::Count] })],
}

fn column_name(field: Field) -> String {
    match field { Field::Body => "body", Field::Number => "n", Field::Unindexed => "unindexed" }.into()
}

fn column(field: Field) -> ColumnDef {
    let ty = if step::is_text(field) { ColumnType::Utf8 } else { ColumnType::Int64 };
    ColumnDef { name: column_name(field), ty, nullable: false, backfill: None }
}

/// A table with the columns `body` (text), `n` and `unindexed` (integers above zero), whose rows expire.
pub fn definition(table: TableName) -> TableDef {
    let (valid_mode, expires) = step::table_modes();
    let index = |name: &str, kind| IndexDef { name: name.into(), kind };
    TableDef {
        table,
        columns: vec![
            column(Field::Body), column(Field::Number), column(Field::Unindexed),
            ColumnDef { name: "point".into(), ty: ColumnType::Point, nullable: false, backfill: None },
        ],
        indexes: vec![
            index("by_point", IndexKind::Spatial { column: "point".into(), filter_fields: Vec::new() }),
            index("text", IndexKind::Text { column: column_name(step::index_column(Index::Text)), analyzer: Default::default(), filter_fields: Vec::new() }),
            index("by_n", IndexKind::Ordered { columns: vec![column_name(step::index_column(Index::Ordered))] }),
            index("total", IndexKind::Total {
                group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: None,
            }),
        ],
        valid_mode: valid_mode.into(), expires, primary_key: vec!["_id".into()], partition_by: None,
    }
}

/// The reads of every place of the table that [`definition`] defines.
pub fn cases(def: &TableDef) -> Vec<Case> {
    reads().into_iter().map(|(operator, filter, shape)| {
        let query = Query {
            predicate: Predicate {
                table: def.table.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All, filter,
            },
            shape, staged: Default::default(), section_after: None,
        };
        let unit = query_posting(&query);
        let spatial = step::spatial_filter(query.predicate.row_filter().map(Filter::has_spatial));
        let choice = PageOperator::lower(&query, unit.as_ref(), spatial, || OrderedQuery::plan(&query, def, RowAccess::All, unit.as_ref()));
        let selected = step::selection(choice).map(|operator| name(&operator));
        Case { operator, selected, query }
    }).collect()
}
