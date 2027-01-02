//! A batch of typed queries at one admitted cut: what a store answers itself, what the shared evaluation answers, and the
//! order and the work of both.

use std::{collections::BTreeMap, future::Future};

use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::read_token::{AnswerReadToken, TokenPayload};
use rtdb_read::{count_contributors::Request, filter::Predicate, query::Query, read::{ColumnarRows, TypedAnswer}};
use rtdb_schema::model::{Defined, TableName};
use rtdb_storage_encoding::coord::TimedCut;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_step;

use crate::sections::{
    count_contributors, read::{record_work, QueryWork, ReadReport, ReadResult, SectionSource, TypedPages, WorkClock},
    query_witness::{can_record, QueryReplay},
};

/// A store at one admitted cut, with the masks and the definitions of that cut.
pub trait TypedReadView: SectionSource {
    /// Prepares the view for the queries that the shared evaluation answers, and that a recording reads again.
    fn admit(&mut self, _queries: &[Query], _definitions: &BTreeMap<TableName, Defined>) {}

    /// Fast synchronous pre-check before boxing and polling [`Self::direct`].
    fn may_answer_direct(&self, _read: &DirectRead<'_>) -> bool { true }

    /// Answers one query from an index or a column layout that only this store has. None leaves it to the shared evaluation,
    /// which gives the same rows, resume point and evidence.
    fn direct(&self, _read: DirectRead<'_>, _budget: &mut Self::Budget) -> impl Future<Output = Result<Option<DirectAnswer>>> + Send {
        std::future::ready(Ok(None))
    }
}

/// What the queries of a batch share: the cut and its evidence, the reader, and how the answers leave.
#[derive(Clone, Copy)]
pub struct TypedBatch<'a> {
    pub definitions: &'a BTreeMap<TableName, Defined>,
    pub cut: TimedCut,
    pub scope: &'a ScopeFilter,
    pub erasures: [u8; 32],
    pub incarnation: u64,
    pub clock: Option<WorkClock<'a>>,
    pub report: &'a ReadReport,
    /// The most bytes of one output page. It bounds no walk of an index.
    pub max_page_bytes: Option<u64>,
    /// Whether the answers are recorded, so that each keeps the evidence of its rows.
    pub records: bool,
    /// Whether the reader takes a page of rows as columns.
    pub columns: bool,
}

/// One query that a store may answer itself.
#[derive(Clone, Copy)]
pub struct DirectRead<'a> {
    pub index: usize,
    pub query: &'a Query,
    pub defined: &'a Defined,
    pub batch: &'a TypedBatch<'a>,
}

impl DirectRead<'_> {
    /// Whether the answer must keep the evidence that a recording of it needs.
    pub fn records(&self) -> bool { batch_step::record_direct(self.batch.records.then(|| can_record(self.query))) }
}

pub struct DirectAnswer {
    pub answer: TypedAnswer,
    pub columns: Option<ColumnarRows>,
    pub work: Option<QueryWork>,
}

/// The answers in request order, with the pages that left as columns by query index.
pub struct Evaluated {
    pub result: ReadResult,
    pub columns: BTreeMap<usize, ColumnarRows>,
}

impl<'a> TypedBatch<'a> {
    /// The definition that a store may answer `query` under by itself. A page with a byte limit, a description, a family and a
    /// membership need the shared evaluation, and so does each query that it must refuse.
    fn admits_direct(&self, query: &Query) -> Option<&'a Defined> {
        let Predicate { table, partition_prefixes: families, .. } = &query.predicate;
        let defined = self.definitions.get(table)?;
        let direct = self.max_page_bytes.is_none() && !query.is_describe()
            && batch_step::independent_query(families.len(), query.predicate.has_membership());
        direct.then_some(defined)
    }

    async fn pages<V: TypedReadView>(
        &self, view: &mut V, budget: &mut V::Budget, queries: &[Query], report: &ReadReport,
    ) -> Result<ReadResult> {
        TypedPages::plan(queries).with_max_page_bytes(self.max_page_bytes).evaluate(
            view, budget, self.definitions, self.cut, self.scope, self.erasures, self.incarnation, self.clock, report,
        ).await
    }

    /// The work of a refused batch, each query in its slot.
    fn record_refused(&self, queries: usize, direct: &BTreeMap<usize, DirectAnswer>, shared: &[usize], work: Vec<QueryWork>) {
        if !self.report.enabled() { return; }
        let mut slots = vec![QueryWork::empty(); queries];
        let direct = direct.iter().filter_map(|(index, answer)| Some((*index, answer.work.clone()?)));
        for (index, work) in direct.chain(shared.iter().copied().zip(work)) {
            if let Some(slot) = slots.get_mut(index) { *slot = work; }
        }
        record_work(self.report, &slots);
    }
}

async fn direct_answers<V: TypedReadView>(
    view: &mut V, budget: &mut V::Budget, batch: &TypedBatch<'_>, queries: &[Query],
) -> Result<(BTreeMap<usize, DirectAnswer>, Vec<usize>)> {
    let mut direct = BTreeMap::new();
    let mut shared = Vec::new();
    for (index, query) in queries.iter().enumerate() {
        let answer = match batch.admits_direct(query) {
            Some(defined) => {
                let read = DirectRead { index, query, defined, batch };
                if view.may_answer_direct(&read) && query.check(&defined.def).is_ok() {
                    Box::pin(view.direct(read, budget)).await
                } else {
                    Ok(None)
                }
            }
            None => Ok(None),
        };
        match answer {
            Ok(Some(mut answer)) => {
                answer.answer.record_expiry_instant(&query.predicate, batch.cut, view.expiry_at());
                direct.insert(index, answer);
            }
            Ok(None) => shared.push(index),
            Err(error) => {
                batch.record_refused(queries.len(), &direct, &[], Vec::new());
                return Err(error);
            }
        }
    }
    Ok((direct, shared))
}

/// Each query is answered once, by the store where it can and else with the others in one shared evaluation.
pub async fn evaluate<V: TypedReadView>(
    view: &mut V, budget: &mut V::Budget, batch: &TypedBatch<'_>, queries: &[Query],
) -> Result<Evaluated> {
    let (direct, shared) = direct_answers(view, budget, batch, queries).await?;
    if direct.is_empty() {
        view.admit(queries, batch.definitions);
        let result = batch.pages(view, budget, queries, batch.report).await?;
        return Ok(Evaluated { result, columns: BTreeMap::new() });
    }
    let rest = if shared.is_empty() {
        ReadResult { answers: Vec::new(), fuse_inputs: BTreeMap::new(), work: Vec::new() }
    } else {
        let asked: Vec<_> = shared.iter().filter_map(|index| queries.get(*index)).cloned().collect();
        // A recording reads the dependencies of every query through this view, those that the store answered included.
        view.admit(if batch.records { queries } else { &asked }, batch.definitions);
        let report = ReadReport::from(batch.report.enabled());
        match Box::pin(batch.pages(view, budget, &asked, &report)).await {
            Ok(result) => result,
            Err(error) => {
                batch.record_refused(queries.len(), &direct, &shared, report.refused());
                return Err(error);
            }
        }
    };
    assemble_answers(batch, queries, direct, &shared, rest)
}

fn assemble_answers(
    batch: &TypedBatch<'_>, queries: &[Query], mut direct: BTreeMap<usize, DirectAnswer>,
    shared: &[usize], mut rest: ReadResult,
) -> Result<Evaluated> {
    let fuse_inputs = shared.iter().enumerate()
        .filter_map(|(position, index)| Some((*index, rest.fuse_inputs.remove(&position)?))).collect();
    let (mut answers, mut work, mut columns) = (Vec::with_capacity(queries.len()), Vec::new(), BTreeMap::new());
    let (mut rest_answers, mut rest_work) = (rest.answers.into_iter(), rest.work.into_iter());
    for index in 0..queries.len() {
        if let Some(found) = direct.remove(&index) {
            answers.push(found.answer);
            work.extend(found.work);
            if let Some(page) = found.columns { columns.insert(index, page); }
        } else {
            answers.push(rest_answers.next().ok_or_else(unanswered)?);
            work.extend(rest_work.next());
        }
    }
    if batch.report.enabled() { record_work(batch.report, &work); }
    Ok(Evaluated { result: ReadResult { answers, fuse_inputs, work }, columns })
}

fn unanswered() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::QUERY_EXECUTION_FAILED, "The typed engine left a query without an answer")
}

/// A recorded count that the caller presents, and the query of its contributors that the recording admits.
pub struct Redemption<'a> {
    query: [Query; 1],
    observation: QueryReplay,
    request: &'a Request,
}

impl<'a> Redemption<'a> {
    /// The recording must be of the cut, the incarnation, the scope and the selection that the caller now names.
    pub fn admit(
        observation: QueryReplay, query: &Query, request: &'a Request, cut: rtdb_storage_encoding::coord::Cut, incarnation: u64, scope: &ScopeFilter,
    ) -> Result<Self> {
        let query = count_contributors::query_at(&observation, query, cut, incarnation, scope)?;
        Ok(Self { query: [query], observation, request })
    }

    pub fn queries(&self) -> &[Query] { &self.query }
    pub fn observation(&self) -> &QueryReplay { &self.observation }
}

/// Counts again at the cut of the recording, and pages through the rows that the count holds.
pub async fn redeem<V: TypedReadView>(
    view: &mut V, budget: &mut V::Budget, batch: &TypedBatch<'_>, redemption: &mut Redemption<'_>,
) -> Result<ReadResult> {
    let Redemption { query, observation, request } = redemption;
    let [asked] = &mut *query;
    let defined = batch.definitions.get(&asked.predicate.table).ok_or_else(AnswerReadToken::invalid)?;
    count_contributors::rebind_cursor(view, defined, batch.scope, batch.erasures, batch.incarnation, asked)?;
    view.admit(&*query, batch.definitions);
    let mut result = batch.pages(view, budget, &*query, batch.report).await?;
    let [asked] = &*query;
    let answer = result.answers.first_mut().ok_or_else(unanswered)?;
    answer.count_contributors = Some(count_contributors::page(
        view, defined, budget, batch.scope, asked, batch.cut, answer, observation, request,
    ).await?);
    answer.check_page_bytes(batch.max_page_bytes)?;
    Ok(result)
}
