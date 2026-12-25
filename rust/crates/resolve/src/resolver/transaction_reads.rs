use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::read::{DatabaseCapture, Read, with_own_writes};
use rtdb_domain::claim::ClaimReads;
use rtdb_observe::SpanContext;
use rtdb_query::{OverlaidCapture, PreparedQuery, QueryContext, QueryCursor};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, labels::DecisionVisibility, time::Interval, timestamp::Timestamp, value::Value};

use super::{ResolveContext, TransactionWrites, open_read_query, time_value};

pub(super) struct TransactionReads<'a> {
    /// The read the transaction resolves against.
    pub(super) base: Read,
    pub(super) options: &'a SubmitOptions,
    pub(super) context: &'a ResolveContext,
    visibility: DecisionVisibility,
    pub(super) trace_parent: Option<SpanContext>,
    pub(super) claim_reads: Option<Arc<ClaimReads>>,
}

impl<'a> TransactionReads<'a> {
    pub(super) fn new(base: Read, options: &'a SubmitOptions, context: &'a ResolveContext, visibility: DecisionVisibility) -> Self {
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

    pub(super) async fn open_query(&self, writes: &TransactionWrites<'_>, time: Timestamp, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.context_with(Some(writes), time, &self.options.default_tz, self.asker_in_public(), Arc::clone(&self.context.side_indexes)).await?;
        if rtdb_effects::buggify!("resolve::delay_claim_read") {
            rtdb_effects::yield_now().await;
        }
        open_read_query(context, sql, arguments, self.claim_reads.as_deref()).await
    }

    pub(super) async fn scan_insert_intervals(&self, writes: &TransactionWrites<'_>, table: &TableRef, iids: BTreeSet<Iid>, valid: Interval, names: &[&str]) -> Result<Option<QueryCursor>> {
        use rtdb_plan::{Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};

        if !self.contains_table(writes, table)? {
            if let Some(reads) = &self.claim_reads { reads.record_iids(table, &iids); }
            return Ok(None);
        }
        let context = self.context_with(Some(writes), writes.tx_key().system_time, &self.options.default_tz, self.asker_in_public(), Arc::new(rtdb_query::SideIndexes::empty())).await?;
        let table = context.catalog.table(&QualifiedTable { database: self.context.database.clone(), table: table.clone() })?
            .ok_or_else(|| Anomaly::from_code(crate::errors::INSERT_TABLE, "Insert table disappeared from its ordered snapshot"))?;
        let columns = names.iter().copied().enumerate().map(|(index, name)| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: table.scan_column_type(name),
        }).collect();
        let scan = Relation::scan(Scan {
            table, columns,
            valid_time: TemporalFilter::FromTo { from: Expr::Literal(time_value(valid.lower())), to: Expr::Literal(time_value(valid.upper())) },
            system_time: TemporalFilter::Default, clamp_valid_time: false,
            access: rtdb_plan::ScanAccess::from_points(Some(iids)), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
        })?;
        let query = PreparedQuery::new_in(Arc::new(scan), &context.memory)?;
        if let Some(reads) = &self.claim_reads {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&[])));
        }
        if rtdb_effects::buggify!("resolve::delay_interval_scan") {
            rtdb_effects::yield_now().await;
        }
        query.execute_columns(context, Vec::new()).await.map(Some)
    }
}
