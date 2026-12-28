use bytes::Bytes;
use rtdb_client_api::{
    filter::{Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{
        equijoin::Mode, join_chain::TupleColumn,
        join_read::{Join, JoinAnswer, JoinMeasure, JoinOn, JoinOrder, JoinOutput, JoinQuery, JoinWindow, WindowOp}, Query, Shape,
    },
    submit::{Guard, Mutation, PutRow, Submit, Term},
};
use rtdb_client_api::{DatabaseId, LogId};

use super::{Adapter, Result, rules, submit::SubmitTerminal, typed, wire};
use rtdb_conformance::{Batch, applied_position};
use wire::query_work::AccessPath;

const PLACE: &[u8] = b"tenant\0work";

impl Adapter {
    /// Read work is reported per query only when requested, and an admitted refusal carries the work done before it.
    pub(super) async fn refusal_query_work(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let count = |table: &TableName| -> Result<wire::Query> {
            let query = Query {
                predicate: Predicate {
                    table: table.clone(), partition_in: [PLACE.to_vec()].into(), partition_prefixes: Default::default(),
                    valid: ValidSelect::All, filter: None,
                },
                shape: Shape::Count, staged: Default::default(), section_after: None,
            };
            Ok(typed::query_to_wire(&query, None)?)
        };
        let (name, id, writer_epoch) = (self.target.name.clone(), Bytes::copy_from_slice(&self.target.id), self.target.writer_epoch);
        let read = |queries, report_work| rtdb_adapter_api::v1::QueryRequest {
            database: name.clone(), identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(id.clone())),
            writer_epoch, queries, report_work, wait_millis: 10_000, ..Default::default()
        };
        for report_work in [true, false] {
            let page = self.read_page(read(vec![count(&table)?], report_work)).await?;
            Self::read_reports(report_work, &page.work)?;
        }
        let missing = TableName::new("app", &format!("work_missing_{}", self.scope.simple())).ok_or("an invalid table name")?;
        for report_work in [true, false] {
            let refusal = self.read_refusal(read(vec![count(&table)?, count(&missing)?], report_work)).await?;
            Self::missing_reports(report_work, &missing, &refusal)?;
        }
        Ok(())
    }

    fn read_reports(requested: bool, reports: &[wire::QueryWork]) -> Result<()> {
        use rtdb_typed_model::planning::{PhysicalStrategy, PlanDomain};
        if !rules::work_count(requested, 1, reports.len()) {
            return Err(format!("unexpected read work {reports:?}").into());
        }
        for work in reports {
            let plan = typed::work::plan_receipt_from_wire(work.plan.as_ref().ok_or("missing count plan")?)?;
            if !rules::count_work(work.access() == AccessPath::PartitionSeek, work.rows_examined, work.rows_returned,
                work.submit.is_some(), plan.domain == PlanDomain::Scan, plan.chosen == PhysicalStrategy::PartitionScan) {
                return Err(format!("unexpected read work {work:?}").into());
            }
        }
        Ok(())
    }

    fn missing_reports(requested: bool, missing: &TableName, refusal: &wire::Refusal) -> Result<()> {
        if !rules::missing_table(refusal.reason(), &missing.schema, &missing.name) {
            return Err(format!("expected the missing table's refusal, received {refusal:?}").into());
        }
        if !rules::work_count(requested, 2, refusal.work.len()) || !refusal.work.iter().all(|work|
            rules::no_work(work.access() == AccessPath::NoAccess, work.rows_examined, work.rows_returned,
                work.plan.is_some(), work.join.is_some(), work.submit.is_some())) {
            return Err(format!("unexpected refusal work {:?}", refusal.work).into());
        }
        Ok(())
    }

    /// An unwitnessed read at a named position gives the same count, presents nothing and carries its seal only when asked.
    pub(super) async fn unwitnessed_read(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let query = typed::query_to_wire(&Query {
            predicate: Predicate {
                table, partition_in: [PLACE.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
            },
            shape: Shape::CompleteCount, staged: Default::default(), section_after: None,
        }, None)?;
        let head = rtdb_adapter_api::v1::QueryRequest {
            database: self.target.name.clone(), identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, queries: vec![query], wait_millis: 10_000, ..Default::default()
        };
        let witnessed = self.read_page(head.clone()).await?;
        let position = witnessed.cut.as_ref().ok_or("the read page lacks its cut")?.told().map_err(|refused| refused.to_string())?.position;
        let named = rtdb_adapter_api::v1::QueryRequest { selector: Some(rtdb_adapter_api::v1::query_request::Selector::At(position)), ..head };
        for request in [
            named.clone(),
            rtdb_adapter_api::v1::QueryRequest { unwitnessed: true, ..named.clone() },
            rtdb_adapter_api::v1::QueryRequest { unwitnessed: true, require_cut_evidence: true, ..named.clone() },
        ] {
            let unwitnessed = request.unwitnessed;
            let sealed = rules::sealed(unwitnessed, request.require_cut_evidence);
            let page = self.read_page(request).await?;
            assert_eq!(page.evidence.is_some(), sealed);
            Self::same_count(&page, &witnessed, unwitnessed)?;
        }
        let refusal = self.read_refusal(rtdb_adapter_api::v1::QueryRequest { unwitnessed: true, request_query_witnesses: true, ..named }).await?;
        assert!(rules::invalid_request(refusal.reason()), "received {refusal:?}");
        Ok(())
    }

    fn same_count(page: &wire::ReadPage, witnessed: &wire::ReadPage, unwitnessed: bool) -> Result<()> {
        use wire::read_footprint::Dependency;
        let ([answer], [expected]) = (page.answers.as_slice(), witnessed.answers.as_slice()) else {
            return Err("expected one read answer".into());
        };
        assert!(rules::unrecorded_count(answer.answer == expected.answer,
            answer.witness.as_ref().map_or(0, |w| w.token.len()), answer.witness.as_ref().map_or(0, |w| w.recipe.len())));
        assert!(answer.summary_footprint.iter().all(|footprint|
            matches!(footprint.dependency, Some(Dependency::Unwitnessed(_))) == unwitnessed));
        Ok(())
    }

    /// A join answers pairs, windows and groups at one named cut, goes on from the rows that the caller has, and stands alone in its read.
    pub(super) async fn join(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let notes = Predicate {
            table, partition_in: [PLACE.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        };
        let id = |relation| TupleColumn { relation, field: rtdb_client_api::model::ID.into() };
        let query = JoinQuery {
            base: notes.clone(),
            joins: vec![Join {
                relation: notes, mode: Mode::Inner,
                on: vec![JoinOn { left: TupleColumn { relation: 0, field: "body".into() }, right: "body".into() }],
            }],
            output: JoinOutput::Rows(vec![id(0), id(1)]), order: vec![JoinOrder { output: 1, descending: true }], skip: 0, limit: 3,
        };
        let head = rtdb_adapter_api::v1::QueryRequest {
            database: self.target.name.clone(), identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.target.id))),
            writer_epoch: self.target.writer_epoch, wait_millis: 10_000, unwitnessed: true, join: Some(typed::join_to_wire(&query)?),
            ..Default::default()
        };
        let first = self.read_page(head.clone()).await?;
        let position = first.cut.as_ref().ok_or("the read page lacks its cut")?.told().map_err(|refused| refused.to_string())?.position;
        let named = rtdb_adapter_api::v1::QueryRequest { selector: Some(rtdb_adapter_api::v1::query_request::Selector::At(position)), ..head };
        let answer = async |adapter: &mut Self, query: &JoinQuery| -> Result<JoinAnswer> {
            let page = adapter.read_page(rtdb_adapter_api::v1::QueryRequest { join: Some(typed::join_to_wire(query)?), ..named.clone() }).await?;
            assert!(rules::join_only(page.answers.len(), page.definitions.len()));
            Ok(typed::join_answer(query, page.join.as_ref().ok_or("the read page lacks its join")?)?)
        };
        let begun = answer(self, &query).await?;
        assert_eq!(begun, typed::join_answer(&query, first.join.as_ref().ok_or("the read page lacks its join")?)?);
        let rest = answer(self, &JoinQuery { skip: 3, ..query.clone() }).await?;
        assert!(rules::join_pages(begun.rows.len(), begun.more, rest.rows.len(), rest.more));
        let rows: Vec<_> = begun.rows.into_iter().chain(rest.rows).collect();
        assert!(rows.is_sorted_by(|one, next| rules::join_order(next[1] < one[1], next[1] == one[1], one[0] < next[0])));

        let best = JoinQuery {
            output: JoinOutput::Window(JoinWindow {
                columns: vec![id(0), id(1)], partition_by: vec![0],
                order: vec![JoinOrder { output: 1, descending: true }], op: WindowOp::Rank { per_partition_limit: Some(1) },
            }),
            ..query.clone()
        };
        let ranked = answer(self, &best).await?;
        assert!(!ranked.more);
        assert_eq!(ranked.rows, rows.iter().take(2).map(|row| {
            let mut row = row.clone();
            row.push(Value::Int64(1));
            row
        }).collect::<Vec<_>>());

        let counted = JoinQuery { output: JoinOutput::Groups { by: vec![id(0)], measures: vec![JoinMeasure::Count] }, order: vec![], ..query };
        let groups = answer(self, &counted).await?;
        assert_eq!(groups.rows.iter().map(|row| &row[1]).collect::<Vec<_>>(), [&Value::Int64(2), &Value::Int64(2)]);

        let refusal = self.read_refusal(rtdb_adapter_api::v1::QueryRequest { request_query_witnesses: true, unwitnessed: false, ..named.clone() }).await?;
        assert!(rules::invalid_request(refusal.reason()), "received {refusal:?}");
        Ok(())
    }

    async fn read_page(&mut self, body: rtdb_adapter_api::v1::QueryRequest) -> Result<wire::ReadPage> {
        let request = self.request(body);
        let reply = self.data.read(request).await?.into_inner().message().await?.ok_or("the read stream was empty")?;
        match reply.outcome {
            Some(rtdb_adapter_api::v1::query_frame::Outcome::Page(page)) => Ok(page),
            other => Err(format!("expected a read page, received {other:?}").into()),
        }
    }

    /// A refused Submit reports its decision work only when requested.
    pub(super) async fn refusal_submit_work(&mut self) -> Result<()> {
        let table = self.work_table().await?;
        let database = DatabaseId(self.target.id);
        for (retry, report_work) in [(10, true), (11, false)] {
            let retry_key = rules::retry_key(self.scope.as_bytes(), retry);
            let retry_key = rtdb_client_api::RetryIdentity::perpetual(retry_key)?;
            let submit = Submit {
                blinding: None, database_id: LogId::of(database).bytes(), retry_key,
                guards: vec![Guard::Absent {
                    predicate: Predicate {
                        table: table.clone(), partition_in: [PLACE.to_vec()].into(), partition_prefixes: Default::default(),
                        valid: ValidSelect::All, filter: None,
                    },
                }],
                ops: vec![Mutation::Put { table: table.clone(), row: Self::work_row(&table, 3) }],
                within: None,
            };
            let mut body = typed::submit_to_wire(&submit, database, &self.target.name, self.target.writer_epoch, None)?;
            body.report_work = report_work;
            let SubmitTerminal::Reply(reply, _) = self.submit_terminal(body).await? else {
                return Err("expected a typed submit refusal".into());
            };
            let Some(rtdb_adapter_api::v1::receipt::Outcome::Refusal(refusal)) = reply.outcome else {
                return Err(format!("expected the guard's refusal, received {reply:?}").into());
            };
            Self::submit_reports(report_work, &refusal)?;
        }
        Ok(())
    }

    fn submit_reports(requested: bool, refusal: &wire::Refusal) -> Result<()> {
        if !rules::absent_guard_failed(refusal.reason()) {
            return Err(format!("expected the absent guard to fail, received {refusal:?}").into());
        }
        if !rules::work_count(requested, 1, refusal.work.len()) || !refusal.work.iter().all(|work|
            rules::guard_work(work.access, work.rows_examined, work.rows_returned, work.plan.is_some(),
                work.submit.as_ref().map(|submit| submit.guard_checks))) {
            return Err(format!("unexpected submit work {:?}", refusal.work).into());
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
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let batch = Batch {
            at: super::now(), retry: 1, guards: Vec::new(), within: None,
            ops: vec![
                Mutation::Define(def),
                Mutation::Put { table: table.clone(), row: Self::work_row(&table, 1) },
                Mutation::Put { table: table.clone(), row: Self::work_row(&table, 2) },
            ],
        };
        let decision = self.submit_batch(&batch).await?;
        applied_position(&decision).ok_or_else(|| format!("the work table was not written: {decision:?}"))?;
        Ok(table)
    }

    fn work_row(table: &TableName, id: u8) -> PutRow {
        PutRow {
            key: rtdb_typed_model::model::PrimaryKey { prefix: PLACE.to_vec(), suffix: vec![id] }, units: [table.name.as_bytes().to_vec()].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("body".into(), Term::Value(Value::Utf8("work".into())))].into(),
        }
    }
}

impl Adapter {
    /// Answer recipes are funded by one shared read envelope across guards rather than by the per-operation budget.
    pub(super) async fn shared_answer_recipe_budget(&mut self) -> Result<()> {
        use rtdb_index::read_token::READ_ENVELOPE_BYTES;
        use rtdb_client_api::submit::SUBMIT_ENVELOPE;

        let per_operation = SUBMIT_ENVELOPE.max_bytes_per_operation as usize;
        let guard = |recipe: usize| wire::Guard {
            guard: Some(wire::guard::Guard::Query(wire::QueryWitness {
                token: Bytes::from_static(&[1; 32]), recipe: Bytes::from(vec![7; recipe]),
            })),
        };
        let (name, id, writer_epoch, scope) =
            (self.target.name.clone(), Bytes::copy_from_slice(&self.target.id), self.target.writer_epoch, self.scope);
        let body = |retry: u8, guards: Vec<wire::Guard>| {
            let retry_key = rules::retry_key(scope.as_bytes(), retry);
            rtdb_adapter_api::v1::TransactRequest {
                database: name.clone(), database_id: id.clone(),
                bound: Some(rtdb_adapter_api::v1::transact_request::Bound::of(writer_epoch)),
                retry_identity: Some(wire::RetryKey {
                    kind: Some(wire::retry_key::Kind::Perpetual(retry_key.into())),
                }),
                conditions: guards.len() as u64,
                guards,
                within: Some(wire::HistoryWindow::open()), incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..Default::default()
            }
        };
        let single = rules::single_recipe(per_operation, READ_ENVELOPE_BYTES)
            .expect("the read envelope exceeds the operation budget");
        let admitted = self.submit_refusal(body(20, vec![guard(single)])).await?;
        if !rules::recipe_refusal(rules::RecipeProbe::Single, admitted.reason()) {
            return Err(format!("a recipe beyond the operation budget but within the read envelope was refused for size: {admitted:?}").into());
        }
        let shared = rules::recipe_share(READ_ENVELOPE_BYTES);
        let exceeded = self.submit_refusal(body(21, vec![guard(shared), guard(shared)])).await?;
        if !rules::recipe_refusal(rules::RecipeProbe::Pair, exceeded.reason()) {
            return Err(format!("two recipes past the shared read envelope were not refused by it: {exceeded:?}").into());
        }
        Ok(())
    }

    async fn submit_refusal(&mut self, body: rtdb_adapter_api::v1::TransactRequest) -> Result<wire::Refusal> {
        match self.submit_terminal(body).await? {
            SubmitTerminal::Reply(rtdb_adapter_api::v1::Receipt { outcome: Some(rtdb_adapter_api::v1::receipt::Outcome::Refusal(refusal)), .. }, _) => Ok(refusal),
            SubmitTerminal::Reply(reply, _) => Err(format!("expected a submit refusal, received {reply:?}").into()),
            SubmitTerminal::RefusalStatus(status) => rtdb_adapter_api::status::decode_refusal(&status)?.ok_or_else(|| status.into()),
        }
    }
}
