use std::{collections::VecDeque, sync::{Arc, Mutex}};

use async_trait::async_trait;
use crate::RaisedFloor;
use rtdb_typed_model::{
    filter::{Keyset, ValidSelect}, model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime},
    read::AdapterOrigin, submit::Submit,
};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Version};
use rtdb_value::timestamp::Timestamp;

use super::*;
use crate::{
    Decision, Feed, Follow, JoinRequest, JoinedPage, ReadPage, Schema, SchemaError, SchemaStatus, SubmitError, TableSchema,
    tests::{ID, wait},
};

/// Answers with the pages it was made with, and keeps what was asked.
struct Pages {
    def: Arc<TableDef>,
    answers: Mutex<VecDeque<Told>>,
    asked: Mutex<Vec<ReadRequest>>,
}

#[async_trait]
impl Database for Pages {
    fn id(&self) -> DatabaseId { ID }
    async fn submit(&self, _: &Submit) -> Result<Decision, SubmitError> { unimplemented!() }
    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        self.asked.lock().unwrap().push(request.clone());
        let answer = self.answers.lock().unwrap().pop_front().unwrap();
        Ok(ReadPage {
            cut: crate::Cut { basis: Cut::new(ID.0, 4), timestamp: Timestamp(9) }, versions: None, verified: None,
            answers: vec![Answered { def: self.def.clone(), answer, observation: None }],
        })
    }
    async fn query_join(&self, _: &JoinRequest) -> Result<JoinedPage, Anomaly> { unimplemented!() }
    async fn changes(&self, _: &Follow) -> Result<Feed, Anomaly> { unimplemented!() }
    fn history_pins(self: std::sync::Arc<Self>) -> Result<std::sync::Arc<dyn crate::PinStore>, Anomaly> { panic!("not asked") }
    async fn retained_floor(&self) -> Result<Version, Anomaly> { unimplemented!() }
    async fn raise_floor(&self, _: Version) -> Result<RaisedFloor<crate::Cut>, Anomaly> { unimplemented!() }
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> { unimplemented!() }
    async fn apply_schema(&self, _: &Schema) -> Result<SchemaStatus, SchemaError> { unimplemented!() }
}

fn view() -> ViewDef {
    ViewDef { name: "newest".into(), scope: vec![], kind: ViewKind::TopK { order: vec!["at".into()], descending: true, limit: 3 } }
}

fn table() -> TableSchema {
    TableSchema {
        def: TableDef {
            table: TableName::new("app", "notes").unwrap(),
            columns: vec![ColumnDef { name: "at".into(), ty: ColumnType::Int64, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        },
        visibility: None,
    }
}

fn pages(def: TableDef, answers: Vec<Told>) -> Pages {
    Pages { def: def.into(), answers: Mutex::new(answers.into()), asked: Mutex::default() }
}

fn request() -> ViewRequest {
    let selected = Predicate {
        table: table().def.table, partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
    };
    ViewRequest { at: ReadAt::Head, view: view(), selected, scope: vec![], expect_versions: None, verify: Verify::No }
}

fn row(id: u8) -> AdapterRow {
    let row = Row {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![id] }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: [("at".into(), Value::Int64(id.into()))].into(),
    };
    (row, AdapterOrigin::Committed { database: None, position: 4 })
}

#[test]
fn a_top_goes_on_at_one_cut_until_it_has_every_row() {
    let key = Keyset(vec![Value::Int64(8), Value::Id(vec![8])]);
    let rest = Continuation::from_bytes(vec![1]);
    let database = pages(table().with_views(&[view()]).unwrap().def, vec![
        Answer::Rows { rows: vec![row(9), row(8)], resume: Some(key.clone()) },
        Answer::SectionRows { rows: vec![], resume: rest.clone() },
        Answer::Rows { rows: vec![row(7), row(6)], resume: None },
    ]);
    let page = wait(database.read_view(&request())).unwrap();
    assert_eq!(page.content, ViewContent::Top(vec![row(9), row(8), row(7)]));
    let asked = database.asked.into_inner().unwrap();
    assert_eq!(asked.iter().map(|asked| asked.at).collect::<Vec<_>>(), [ReadAt::Head, ReadAt::Exact(Version(4)), ReadAt::Exact(Version(4))]);
    let went_on: Vec<_> = asked.iter().map(|asked| {
        let Shape::Rows { after, .. } = &asked.asks[0].query.shape else { panic!("rows") };
        (after.clone(), asked.asks[0].after.clone())
    }).collect();
    assert_eq!(went_on, [(None, None), (Some(key.clone()), None), (Some(key), Some(rest))]);
}

#[test]
fn a_table_that_does_not_keep_the_view_is_refused() {
    let database = pages(table().def, vec![Answer::Rows { rows: vec![row(9)], resume: None }]);
    assert!(wait(database.read_view(&request())).is_err());
}

#[test]
fn a_view_takes_a_name_that_no_index_has() {
    assert!(table().with_views(&[view(), view()]).is_err());
}
