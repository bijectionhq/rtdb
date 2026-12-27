use bytes::Bytes;
use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{
        Query, Shape, equijoin::Mode, join_chain::TupleColumn,
        join_read::{Join, JoinAnswer, JoinMeasure, JoinOn, JoinOrder, JoinOutput, JoinQuery},
    },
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
            database: name.clone(), identity: Some(wire::read_request::Identity::DatabaseId(id.clone())),
            writer_epoch, queries, report_work, wait_millis: 10_000, ..Default::default()
        };
        for report_work in [true, false] {
            let request = self.request(read(vec![count(&table)?], report_work));
            let reply = self.data.read(request).await?.into_inner().message().await?.ok_or("the read stream was empty")?;
            let Some(wire::read_reply::Outcome::Page(page)) = reply.outcome else { return Err("expected a read page".into()) };
            match (report_work, page.work.as_slice()) {
                (true, [work]) if work.access() == AccessPath::PlaceSeek && work.rows_examined == 2
                    && work.rows_returned == 0 && work.submit.is_none()
                    && work.plan.as_ref().and_then(|plan| typed::work::plan_receipt_from_wire(plan).ok()).is_some_and(|plan| {
                        plan.domain == rtdb_typed::planning::PlanDomain::Scan
                            && plan.chosen == rtdb_typed::planning::PhysicalStrategy::PlaceScan
                    }) => {}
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
                || refusal.work.iter().any(|work| {
                    work.access() != AccessPath::NoAccess
                        || work.rows_examined != 0
                        || work.rows_returned != 0
                        || work.plan.is_some()
                        || work.join.is_some()
                        || work.submit.is_some()
                })
            {
                return Err(format!("unexpected refusal work {:?}", refusal.work).into());
            }
        }
        Ok(())
    }

    /// An unwitnessed read at a named position gives the same count, presents nothing and carries its seal only when asked.
    pub(super) async fn unwitnessed_read(&mut self) -> Result<()> {
        use wire::read_footprint::Dependency;

        let table = self.work_table().await?;
        let query = typed::query_to_wire(&Query {
            predicate: Predicate {
                table, places: [PLACE.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
            },
            shape: Shape::CompleteCount, staged: Default::default(), section_after: None,
        }, None)?;
        let head = wire::ReadRequest {
            database: self.target.name.clone(), identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, queries: vec![query], wait_millis: 10_000, ..Default::default()
        };
        let witnessed = self.read_page(head.clone()).await?;
        let position = witnessed.cut.as_ref().ok_or("the read page lacks its cut")?.told().map_err(|refused| refused.to_string())?.position;
        let named = wire::ReadRequest { selector: Some(wire::read_request::Selector::At(position)), ..head };
        for (request, sealed) in [
            (named.clone(), true),
            (wire::ReadRequest { unwitnessed: true, ..named.clone() }, false),
            (wire::ReadRequest { unwitnessed: true, require_cut_evidence: true, ..named.clone() }, true),
        ] {
            let unwitnessed = request.unwitnessed;
            let page = self.read_page(request).await?;
            assert_eq!(page.evidence.is_some(), sealed);
            let ([answer], [expected]) = (page.answers.as_slice(), witnessed.answers.as_slice()) else {
                return Err("expected one read answer".into());
            };
            assert_eq!(answer.answer, expected.answer);
            assert!(answer.recorded_answer.is_empty() && answer.answer_recipe.is_empty());
            assert!(answer.summary_footprint.iter().all(|footprint|
                matches!(footprint.dependency, Some(Dependency::Unwitnessed(_))) == unwitnessed));
        }
        let refusal = self.read_refusal(wire::ReadRequest { unwitnessed: true, record_answers: true, ..named }).await?;
        assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_))), "received {refusal:?}");
        Ok(())
    }

    /// A join answers pairs and groups at one named cut, goes on from the rows that the caller has, and stands alone in its read.
    pub(super) async fn join(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let notes = Predicate {
            table, places: [PLACE.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
        };
        let id = |relation| TupleColumn { relation, field: rtdb_typed::model::ID.into() };
        let query = JoinQuery {
            base: notes.clone(),
            joins: vec![Join {
                relation: notes, mode: Mode::Inner,
                on: vec![JoinOn { left: TupleColumn { relation: 0, field: rtdb_typed::model::PLACE.into() }, right: rtdb_typed::model::PLACE.into() }],
            }],
            output: JoinOutput::Rows(vec![id(0), id(1)]), order: vec![JoinOrder { output: 1, descending: true }], skip: 0, limit: 3,
        };
        let head = wire::ReadRequest {
            database: self.target.name.clone(), identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, wait_millis: 10_000, unwitnessed: true, join: Some(typed::join_to_wire(&query)?),
            ..Default::default()
        };
        let first = self.read_page(head.clone()).await?;
        let position = first.cut.as_ref().ok_or("the read page lacks its cut")?.told().map_err(|refused| refused.to_string())?.position;
        let named = wire::ReadRequest { selector: Some(wire::read_request::Selector::At(position)), ..head };
        let answer = async |adapter: &mut Self, query: &JoinQuery| -> Result<JoinAnswer> {
            let page = adapter.read_page(wire::ReadRequest { join: Some(typed::join_to_wire(query)?), ..named.clone() }).await?;
            assert!(page.answers.is_empty() && page.definitions.is_empty());
            Ok(typed::join_answer(query, page.join.as_ref().ok_or("the read page lacks its join")?)?)
        };
        let begun = answer(self, &query).await?;
        assert_eq!(begun, typed::join_answer(&query, first.join.as_ref().ok_or("the read page lacks its join")?)?);
        let rest = answer(self, &JoinQuery { skip: 3, ..query.clone() }).await?;
        assert_eq!((begun.rows.len(), begun.more, rest.rows.len(), rest.more), (3, true, 1, false));
        let rows: Vec<_> = begun.rows.into_iter().chain(rest.rows).collect();
        assert!(rows.is_sorted_by(|one, next| (&next[1], &one[0]) < (&one[1], &next[0])));

        let counted = JoinQuery { output: JoinOutput::Groups { by: vec![id(0)], measures: vec![JoinMeasure::Count] }, order: vec![], ..query };
        let groups = answer(self, &counted).await?;
        assert_eq!(groups.rows.iter().map(|row| &row[1]).collect::<Vec<_>>(), [&Value::Int64(2), &Value::Int64(2)]);

        let refusal = self.read_refusal(wire::ReadRequest { record_answers: true, unwitnessed: false, ..named.clone() }).await?;
        assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_))), "received {refusal:?}");
        Ok(())
    }

    async fn read_page(&mut self, body: wire::ReadRequest) -> Result<wire::ReadPage> {
        let request = self.request(body);
        let reply = self.data.read(request).await?.into_inner().message().await?.ok_or("the read stream was empty")?;
        match reply.outcome {
            Some(wire::read_reply::Outcome::Page(page)) => Ok(page),
            other => Err(format!("expected a read page, received {other:?}").into()),
        }
    }

    /// A refused Submit reports its decision work only when requested.
    pub(super) async fn refusal_submit_work(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let database = DatabaseId(self.target.id);
        for (retry, report_work) in [(10, true), (11, false)] {
            let mut retry_key = self.scope.as_bytes().to_vec();
            retry_key.push(retry);
            let retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual(retry_key)?;
            let submit = Submit {
                fence_lineage: None, blinding: None, database_id: LogId::of(database).bytes(), retry_key,
                guards: vec![Guard::Absent {
                    predicate: Predicate {
                        table: table.clone(), places: [PLACE.to_vec()].into(), families: Default::default(),
                        valid: ValidSelect::All, filter: None,
                    },
                }],
                ops: vec![Mutation::Put { table: table.clone(), row: Self::work_row(&table, 3) }],
                alternative: None, within: None,
            };
            let mut body = typed::submit_to_wire(&submit, database, &self.target.name, self.target.writer_epoch, None)?;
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
                    && work.plan.is_none()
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
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
            domain: None,
            rewind_exempt: false,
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
        let mut unit = rtdb_value::key_id::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
        unit.extend_from_slice(table.name.as_bytes());
        PutRow {
            id: vec![id], place: PLACE.to_vec(), units: [unit].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("body".into(), Term::Value(Value::Utf8("work".into())))].into(), bound_debits: Default::default(),
        }
    }
}

impl Adapter {
    /// Answer recipes are funded by one shared read envelope across guards rather than by the per-operation budget.
    pub(super) async fn shared_answer_recipe_budget(&mut self) -> Result<()> {
        use rtdb_index::read_token::READ_ENVELOPE_BYTES;
        use rtdb_typed::submit::SUBMIT_ENVELOPE;

        let per_operation = SUBMIT_ENVELOPE.max_bytes_per_operation as usize;
        let guard = |recipe: usize| wire::Guard {
            guard: Some(wire::guard::Guard::Answer(Bytes::from_static(&[1; 32]))),
            answer_recipe: Bytes::from(vec![7; recipe]),
            ..Default::default()
        };
        let (name, id, writer_epoch, scope) =
            (self.target.name.clone(), Bytes::copy_from_slice(&self.target.id), self.target.writer_epoch, self.scope);
        let body = |retry: u8, guards| {
            let mut retry_key = scope.as_bytes().to_vec();
            retry_key.push(retry);
            wire::SubmitRequest {
                database: name.clone(), database_id: id.clone(),
                bound: Some(wire::submit_request::Bound::of(writer_epoch)),
                retry_identity: Some(wire::RetryKey {
                    kind: Some(wire::retry_key::Kind::Perpetual(retry_key.into())),
                }),
                conditions: guards.len() as u64,
                guards,
                within: Some(wire::HistoryWindow::open()), incarnation: Some(wire::submit_request::Incarnation::of(None)), ..Default::default()
            }
        };
        let admitted = self.submit_refusal(body(20, vec![guard(per_operation + 1)])).await?;
        if matches!(admitted.reason, Some(Reason::AppendEnvelopeExceeded(_) | Reason::LimitExceeded(_))) {
            return Err(format!("a recipe beyond the operation budget but within the read envelope was refused for size: {admitted:?}").into());
        }
        let shared = READ_ENVELOPE_BYTES / 2 + 1;
        let exceeded = self.submit_refusal(body(21, vec![guard(shared), guard(shared)])).await?;
        if !matches!(exceeded.reason, Some(Reason::AppendEnvelopeExceeded(_))) {
            return Err(format!("two recipes past the shared read envelope were not refused by it: {exceeded:?}").into());
        }
        Ok(())
    }

    async fn submit_refusal(&mut self, body: wire::SubmitRequest) -> Result<wire::Refusal> {
        match self.submit_terminal(body).await? {
            SubmitTerminal::Reply(wire::SubmitReply { outcome: Some(wire::submit_reply::Outcome::Refusal(refusal)), .. }, _) => Ok(refusal),
            SubmitTerminal::Reply(reply, _) => Err(format!("expected a submit refusal, received {reply:?}").into()),
            SubmitTerminal::RefusalStatus(status) => rtdb_adapter_api::status::decode_refusal(&status)?.ok_or_else(|| status.into()),
        }
    }
}
