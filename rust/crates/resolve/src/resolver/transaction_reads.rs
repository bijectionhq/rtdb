use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::read::{DatabaseCapture, Read, temporal_basis_for_read, with_own_writes, with_own_writes_over};
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_observe::SpanContext;
use rtdb_query::{OverlaidCapture, PreparedQuery, QueryContext, QueryCursor};
use rtdb_tx::resolution::ShardBase;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, time::Interval, timestamp::Timestamp, value::Value};

use super::{ResolveContext, TransactionWrites, open_read_query, time_value};

pub(super) struct TransactionReads<'a> {
    /// The read the transaction resolves against: across shards, home's part.
    pub(super) base: Read,
    /// Across shards (SHARD-v1 §4), every shard's part of the read at its version, `base` among them; `None` at one
    /// shard.
    pub(super) shards: Option<ShardBase>,
    pub(super) options: &'a SubmitOptions,
    pub(super) context: &'a ResolveContext,
    pub(super) trace_parent: Option<SpanContext>,
    pub(super) claim_reads: Option<Arc<ClaimReads>>,
}

impl<'a> TransactionReads<'a> {
    pub(super) fn new(base: Read, options: &'a SubmitOptions, context: &'a ResolveContext) -> Self {
        Self { base, shards: None, options, context, trace_parent: None, claim_reads: None }
    }

    pub(super) fn read(&self, writes: &TransactionWrites<'_>) -> Result<Read> { with_own_writes(&self.base, &writes.buffer) }

    /// The context a statement of the transaction reads in at `time`, its scans consulting `side_indexes`: the base with
    /// the transaction's own writes over it where `writes` is given. Across shards it reads every shard's part as one database, each part serving the
    /// rows its shard owns with the transaction's own writes over every part, so each of them is read once, on the
    /// shard owning its place.
    pub(super) fn context_with(&self, writes: Option<&TransactionWrites<'_>>, time: Timestamp, side_indexes: Arc<rtdb_query::SideIndexes>) -> Result<Arc<QueryContext>> {
        let storage = Arc::clone(&self.context.storage);
        let capture = match (&self.shards, writes) {
            (None, Some(writes)) => DatabaseCapture::from_read(self.read(writes)?, storage)?,
            (None, None) => DatabaseCapture::from_read(self.base.clone(), storage)?,
            (Some(shards), writes) => {
                let reads = shards.parts.iter().map(|(shard, part)| Ok((*shard, match writes {
                    Some(writes) => with_own_writes_over(part, &writes.buffer)?,
                    None => part.clone(),
                }))).collect::<Result<Vec<_>>>()?;
                let basis = temporal_basis_for_read(&reads.first()
                    .ok_or_else(|| Anomaly::fault("rtdb.shard/no-part", "A read across shards holds no part"))?.1)?;
                DatabaseCapture::from_sharded(shards.cut, basis, None, &shards.placement, reads, storage)?
            }
        };
        let capture = OverlaidCapture::new(self.context.database.clone(), capture);
        self.context.query_context_over(&capture, time, &self.options.default_tz, self.trace_parent, side_indexes)
    }

    /// Whether the read with the transaction's own writes holds `table`: across shards, whether any part does, since a
    /// table first written on a shard other than home is in that shard's catalog alone.
    pub(super) fn contains_table(&self, writes: &TransactionWrites<'_>, table: &TableRef) -> Result<bool> {
        match &self.shards {
            None => Ok(self.read(writes)?.contains_table(table)),
            Some(shards) => Ok(writes.buffer.contains_table(table) || shards.parts.iter().any(|(_, part)| part.contains_table(table))),
        }
    }

    pub(super) async fn open_query(&self, writes: &TransactionWrites<'_>, time: Timestamp, sql: &str, arguments: Vec<Value>) -> Result<QueryCursor> {
        let context = self.context_with(Some(writes), time, Arc::clone(&self.context.side_indexes))?;
        open_read_query(context, sql, arguments, self.claim_reads.as_deref()).await
    }

    pub(super) async fn index_exists(&self, writes: &TransactionWrites<'_>, time: Timestamp, catalog: &str, name: &str) -> Result<bool> {
        if !writes.buffer.contains_table(&TableRef::new("xt", catalog)) { return Ok(false); }
        let sql = format!("SELECT _id FROM xt.{catalog} WHERE _id = ?");
        let mut query = self.open_query(writes, time, &sql, vec![Value::Utf8(name.into())]).await?;
        Ok(query.next_batch().await?.is_some())
    }

    pub(super) async fn scan_insert_intervals(&self, writes: &TransactionWrites<'_>, table: &TableRef, iids: BTreeSet<Iid>, valid: Interval, names: &[&str]) -> Result<Option<QueryCursor>> {
        use rtdb_plan::{Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};

        if !self.contains_table(writes, table)? {
            if let Some(reads) = &self.claim_reads { reads.record_iids(table, &iids); }
            return Ok(None);
        }
        let context = self.context_with(Some(writes), writes.tx_key().system_time, Arc::new(rtdb_query::SideIndexes::empty()))?;
        let table = context.catalog.table(&QualifiedTable { database: self.context.database.clone(), table: table.clone() })?
            .ok_or_else(|| Anomaly::fault("rtdb.tx/insert-table", "Insert table disappeared from its ordered snapshot"))?;
        let columns = names.iter().copied().enumerate().map(|(index, name)| Field {
            id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: table.scan_column_type(name),
        }).collect();
        let scan = Relation::scan(Scan {
            table, columns,
            valid_time: TemporalFilter::FromTo { from: Expr::Literal(time_value(valid.lower())), to: Expr::Literal(time_value(valid.upper())) },
            system_time: TemporalFilter::Default, clamp_valid_time: false,
            access: rtdb_plan::ScanAccess::from_points(Some(iids)), predicates: Vec::new(), nullness: Default::default(),
        })?;
        let query = PreparedQuery::new_in(Arc::new(scan), &context.memory)?;
        if let Some(reads) = &self.claim_reads {
            reads.record(query.transaction_claim_footprint(&context, rtdb_eval::Parameters::Values(&[])));
        }
        query.execute_columns(context, Vec::new()).await.map(Some)
    }
}
