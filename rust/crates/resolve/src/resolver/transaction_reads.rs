use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::read::{DatabaseCapture, Read, with_own_writes};
use rtdb_domain::claim::reads::ClaimReads;
use rtdb_observe::SpanContext;
use rtdb_query::{OverlaidCapture, PreparedQuery, QueryContext, QueryCursor};
use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use {
    rtdb_storage_encoding::id::Iid,
    rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::{id::TableRef, value::Value},
    rtdb_domain::scope::DecisionScope,
};

use super::{ResolveContext, TransactionWrites, open_read_query, time_value};

#[path = "transaction_reads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_reads_step;
use transaction_reads_step as step;

pub(super) struct TransactionReads<'a> {
    /// The read the transaction resolves against.
    pub(super) base: Read,
    pub(super) options: &'a SubmitOptions,
    pub(super) context: &'a ResolveContext,
    visibility: DecisionScope,
    pub(super) trace_parent: Option<SpanContext>,
    pub(super) claim_reads: Option<Arc<ClaimReads>>,
}

impl<'a> TransactionReads<'a> {
    pub(super) fn new(base: Read, options: &'a SubmitOptions, context: &'a ResolveContext, visibility: DecisionScope) -> Self {
        Self { base, options, context, visibility, trace_parent: None, claim_reads: None }
    }

    pub(super) fn read(&self, writes: &TransactionWrites<'_>) -> Result<Read> { with_own_writes(&self.base, &writes.buffer) }

    /// Whoever sent the write, whose statement brings no search path of its own.
    pub(super) fn asker_in_public(&self) -> rtdb_query::Asker { rtdb_query::Asker::in_public(self.options.user.as_deref()) }

    /// The statement's read context, using the transaction's writes when supplied.
    pub(super) async fn context_with(&self, writes: Option<&TransactionWrites<'_>>, time: Timestamp, timezone: &str, asker: rtdb_query::Asker, side_indexes: Arc<rtdb_query::SideIndexes>) -> Result<Arc<QueryContext>> {
        let read = match writes {
            Some(writes) => self.read(writes)?,
            None => self.base.clone(),
        };
        let capture = DatabaseCapture::from_read(read, Arc::clone(&self.context.storage))?;
        let capture = OverlaidCapture::new(self.context.database.clone(), capture);
        self.context.query_context_over(&capture, time, timezone, asker, self.trace_parent, side_indexes, &self.visibility).await
    }

    /// Whether the read with the transaction’s own writes holds `table`.
    pub(super) fn contains_table(&self, writes: &TransactionWrites<'_>, table: &TableRef) -> Result<bool> {
        Ok(self.read(writes)?.contains_table(table))
    }

    async fn statement_context(
        &self, writes: &TransactionWrites<'_>, time: Timestamp, kind: step::QueryKind,
    ) -> Result<Arc<QueryContext>> {
        let indexes = match step::side_indexes(kind, &self.context.side_indexes) {
            Some(shared) => Arc::clone(shared),
            None => Arc::new(rtdb_query::SideIndexes::empty()),
        };
        self.context_with(Some(writes), time, &self.options.default_tz, self.asker_in_public(), indexes).await
    }

    pub(super) async fn open_query(&self, writes: &TransactionWrites<'_>, time: Timestamp, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.statement_context(writes, time, step::QueryKind::Statement).await?;
        if rtdb_buggify::buggify!("resolve::delay_claim_read") {
            rtdb_effects::yield_now().await;
        }
        open_read_query(self.context.embedded, context, sql, arguments, self.claim_reads.as_deref()).await
    }

    pub(super) async fn scan_insert_intervals(&self, writes: &TransactionWrites<'_>, table: &TableRef, iids: BTreeSet<Iid>, valid: Interval, names: &[&str]) -> Result<Option<QueryCursor>> {
        let claims = match step::interval_read(self.contains_table(writes, table)?, self.claim_reads.as_deref()) {
            step::IntervalRead::Absent(reads) => {
                if let Some(reads) = reads { reads.record_iids(table, &iids); }
                return Ok(None);
            }
            step::IntervalRead::Scan(reads) => reads,
        };
        let context = self.statement_context(writes, writes.tx_key().system_time, step::QueryKind::Intervals).await?;
        let query = self.interval_query(&context, table, iids, valid, names)?;
        if let Some(reads) = claims {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&[])));
        }
        Self::execute_interval_scan(query, context).await
    }

    async fn execute_interval_scan(query: PreparedQuery, context: Arc<QueryContext>) -> Result<Option<QueryCursor>> {
        if rtdb_buggify::buggify!("resolve::delay_interval_scan") {
            rtdb_effects::yield_now().await;
        }
        step::scan_result(query.execute_columns(context, Vec::new()).await)
    }

    fn interval_query(
        &self, context: &QueryContext, table: &TableRef, iids: BTreeSet<Iid>, valid: Interval, names: &[&str],
    ) -> Result<PreparedQuery> {
        use rtdb_plan::{Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};

        let qualified = QualifiedTable { database: self.context.database.clone(), table: table.clone() };
        let table = step::ordered_table(context.catalog.table(&qualified)?)
            .map_err(|()| Anomaly::from_code(crate::errors::INSERT_TABLE, "Insert table disappeared from its ordered snapshot"))?;
        let columns = names.iter().copied().enumerate().map(|(index, name)| {
            let (id, qualified_only, unnamed) = step::projection(index);
            Field {
                id: ColumnId(id), name: name.into(), qualifier: None, qualified_only, unnamed,
                data_type: table.scan_column_type(name),
            }
        }).collect();
        let (from, to) = step::valid_bounds(valid.lower().0, valid.upper().0);
        let (clamp_valid_time, includes_expired) = step::interval_flags();
        let scan = Relation::scan(Scan {
            table, columns,
            valid_time: TemporalFilter::FromTo {
                from: Box::new(Expr::Literal(time_value(Timestamp(from)))),
                to: Box::new(Expr::Literal(time_value(Timestamp(to)))),
            },
            system_time: TemporalFilter::Default, clamp_valid_time,
            access: rtdb_plan::ScanAccess::from_points(step::point_access(iids)),
            predicates: Vec::new(), nullness: Default::default(), includes_expired,
        })?;
        PreparedQuery::new_in(Arc::new(scan), &context.memory)
    }
}
