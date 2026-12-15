use bytes::Bytes;
use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{Query, Shape},
    submit::{Guard, Mutation, PutRow, Submit, Term},
};
use rtdb_value::coord::{DatabaseId, LogId};

use super::{Adapter, Result, submit::SubmitTerminal, typed, wire};
use crate::{Batch, Decision};
use wire::{query_work::AccessPath, refusal::Reason};

const PLACE: &[u8] = b"tenant\0work";

impl Adapter {
    /// Read work is reported per query only when requested, and an admitted refusal carries the work done before it.
    pub(super) async fn refusal_query_work(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let count = |table: &TableName| -> Result<wire::Query> {
            let query = Query {
                predicate: Predicate {
                    table: table.clone(), places: [PLACE.to_vec()].into(), families: Default::default(),
                    valid: ValidSelect::All, filter: None,
                },
                shape: Shape::Count, staged: Default::default(), section_after: None,
            };
            Ok(typed::query_to_wire(&query, None)?)
        };
        let (name, id, writer_epoch) = (self.target.name.clone(), Bytes::copy_from_slice(&self.target.id), self.target.writer_epoch);
        let read = |queries, report_work| wire::ReadRequest {
            database: name.clone(), database_id: Some(id.clone()),
            writer_epoch, queries, report_work, wait_millis: 10_000, ..Default::default()
        };
        for report_work in [true, false] {
            let request = self.request(read(vec![count(&table)?], report_work));
            let reply = self.data.read(request).await?.into_inner().message().await?.ok_or("the read stream was empty")?;
            let Some(wire::read_reply::Outcome::Page(page)) = reply.outcome else { return Err("expected a read page".into()) };
            match (report_work, page.work.as_slice()) {
                (true, [work]) if work.access() == AccessPath::PlaceSeek && work.rows_examined == 2
                    && work.rows_returned == 0 && work.submit.is_none() => {}
                (false, []) => {}
                (_, work) => return Err(format!("unexpected read work {work:?}").into()),
            }
        }
        let missing = TableName::new("app", &format!("work_missing_{}", self.scope.simple())).ok_or("an invalid table name")?;
        for report_work in [true, false] {
            let refusal = self.read_refusal(read(vec![count(&table)?, count(&missing)?], report_work)).await?;
            if !matches!(&refusal.reason, Some(Reason::UnknownTable(unknown)) if unknown.table == Some(typed::table_to_wire(&missing))) {
                return Err(format!("expected the missing table's refusal, received {refusal:?}").into());
            }
            let expected = if report_work { 2 } else { 0 };
            if refusal.work.len() != expected
                || refusal.work.iter().any(|work| work.access() != AccessPath::NoAccess || work.rows_examined != 0 || work.rows_returned != 0)
            {
                return Err(format!("unexpected refusal work {:?}", refusal.work).into());
            }
        }
        Ok(())
    }

    /// A refused Submit reports its decision work only when requested.
    pub(super) async fn refusal_submit_work(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let database = DatabaseId(self.target.id);
        for (retry, report_work) in [(10, true), (11, false)] {
            let mut retry_key = self.scope.as_bytes().to_vec();
            retry_key.push(retry);
            let submit = Submit {
                fence_lineage: None, database_id: LogId::of(database).bytes(), retry_key,
                guards: vec![Guard::Absent {
                    predicate: Predicate {
                        table: table.clone(), places: [PLACE.to_vec()].into(), families: Default::default(),
                        valid: ValidSelect::All, filter: None,
                    },
                }],
                ops: vec![Mutation::Put { table: table.clone(), row: Self::work_row(&table, 3) }],
                alternative: None, within: None,
            };
            let mut body = typed::submit_to_wire(&submit, database, &self.target.name, self.target.writer_epoch, wire::SealKind::Exact, None)?;
            body.report_work = report_work;
            let SubmitTerminal::Reply(reply, _) = self.submit_terminal(body).await? else {
                return Err("expected a typed submit refusal".into());
            };
            let Some(wire::submit_reply::Outcome::Refusal(refusal)) = reply.outcome else {
                return Err(format!("expected the guard's refusal, received {reply:?}").into());
            };
            if !matches!(&refusal.reason, Some(Reason::AssertFailed(failed)) if failed.guard_index == Some(0)) {
                return Err(format!("expected the absent guard to fail, received {refusal:?}").into());
            }
            match (report_work, refusal.work.as_slice()) {
                (true, [work]) if work.access == 0 && work.rows_examined == 0 && work.rows_returned == 0
                    && work.submit.as_ref().is_some_and(|submit| submit.guard_checks >= 1) => {}
                (false, []) => {}
                (_, work) => return Err(format!("unexpected submit work {work:?}").into()),
            }
        }
        Ok(())
    }

    /// A fresh table of this case with two rows at one place.
    async fn work_table(&mut self) -> Result<TableName> {
        let table = TableName::new("app", &format!("work_{}", self.scope.simple())).ok_or("an invalid table name")?;
        if self.definitions.contains_key(&table) {
            return Ok(table);
        }
        let def = TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![], valid_time: false, expires: false, place_by: None,
        };
        let batch = Batch {
            at: super::now(), retry: 1, guards: Vec::new(), alternative: None, within: None, generation_lease: None,
            ops: vec![
                Mutation::Define(def),
                Mutation::Put { table: table.clone(), row: Self::work_row(&table, 1) },
                Mutation::Put { table: table.clone(), row: Self::work_row(&table, 2) },
            ],
        };
        match self.submit_batch(&batch).await? {
            Decision::Applied(_) => Ok(table),
            other => Err(format!("the work table was not written: {other:?}").into()),
        }
    }

    fn work_row(table: &TableName, id: u8) -> PutRow {
        let mut unit = rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
        unit.extend_from_slice(table.name.as_bytes());
        PutRow {
            id: vec![id], place: PLACE.to_vec(), units: [unit].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("body".into(), Term::Value(Value::Utf8("work".into())))].into(), bound_debits: Default::default(),
        }
    }
}
