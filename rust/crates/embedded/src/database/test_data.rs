use super::{Standalone, common::{KEY_PREFIX, table, wait}};
use rtdb_domain::scope::ScopeFilter;
use rtdb_typed_model::{filter::{Predicate, ValidSelect}, query::{Answer, Projection, Query, Shape}};
use rtdb_schema::model::Value;

/// The texts of the notes, by their ids.
pub fn texts(database: &Standalone) -> Vec<String> {
    let snapshot = database.snapshot().unwrap();
    let cut = snapshot.cut();
    let query = Query {
        predicate: Predicate {
            table: table(), partition_in: [KEY_PREFIX.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: vec![], limit: 100, after: None },
        staged: Default::default(), section_after: None,
    };
    let read = wait(snapshot.read(
        &[query], Some(cut.basis.position()), &ScopeFilter::Database, usize::MAX, cut.system_time, None,
    )).unwrap();
    let Answer::Rows { rows, .. } = &read.result.answers[0].answer else { panic!("rows") };
    rows.iter().map(|(row, _)| match &row.columns["text"] {
        Value::Utf8(text) => text.clone(),
        other => panic!("{other:?}"),
    }).collect()
}
