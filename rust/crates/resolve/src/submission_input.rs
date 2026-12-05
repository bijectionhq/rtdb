use std::sync::Arc;

use rtdb_columnar::OwnedBatch;
use rtdb_types::MemoryBudget;
use rtdb_format::PlacedAttemptScope;
use rtdb_tx::{ArrowDocuments, Documents, SqlArguments, TxOp};
use rtdb_types::range_evidence::RangeEvidence;
use rtdb_types::{
    Anomaly, LogicalType, RangeRelation, Result, StructFields, TableRef, Timestamp, TransactionKey,
    Value,
};

/// Positional SQL parameters retained until query execution or write resolution.
#[derive(Clone)]
pub struct SqlParameters(pub(crate) SqlArguments);

impl SqlParameters {
    pub fn from_canonical_arrow_row(batch: OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_canonical_arrow_row(batch, memory).map(Self)
    }

    pub fn from_arrow(batch: OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_arrow(batch, memory).map(Self)
    }

    pub fn types(&self) -> &[LogicalType] {
        self.0.types()
    }
    pub fn execution_types(&self) -> impl Iterator<Item = LogicalType> + '_ {
        self.0.execution_types()
    }
    pub fn row_count(&self) -> usize {
        self.0.row_count()
    }
    pub fn single_arrow_page(&self) -> Option<&OwnedBatch> {
        self.0.single_arrow_page()
    }
    pub fn first_arrow_page(&self) -> Option<&OwnedBatch> {
        self.0.first_arrow_page()
    }
    pub fn append(&mut self, next: Self) -> Result<()> {
        self.0.append(next.0)
    }
}

impl From<SqlArguments> for SqlParameters {
    fn from(arguments: SqlArguments) -> Self {
        Self(arguments)
    }
}

/// An admitted document batch with its Arrow buffers retained for write resolution.
pub struct DocumentInput(ArrowDocuments);

impl DocumentInput {
    pub fn from_ingest_batch(
        batch: &OwnedBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        ArrowDocuments::from_ingest_batch(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn from_batch(batch: &OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        ArrowDocuments::from_batch(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn from_owned_payload(
        batch: &OwnedBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        ArrowDocuments::from_owned_payload(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn coalesce_pages(pages: Vec<Self>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        ArrowDocuments::coalesce_pages(pages.into_iter().map(|page| page.0).collect(), memory)
            .map(Self)
    }

    pub fn row_count(&self) -> usize {
        self.0.row_count()
    }
}

/// An unresolved write that a session can buffer before handing it to the resolver.
#[derive(Clone, Debug)]
#[repr(transparent)]
pub struct WriteOperation(pub(crate) TxOp);

impl WriteOperation {
    pub fn sql(sql: String, parameters: Option<SqlParameters>) -> Self {
        Self(TxOp::Sql {
            sql,
            args: parameters.map(|parameters| parameters.0),
        })
    }

    pub fn put_arrow(table: TableRef, documents: DocumentInput) -> Self {
        Self(TxOp::PutArrowDocs {
            table,
            documents: documents.0,
        })
    }

    pub fn put_rows(
        table: TableRef,
        rows: Vec<StructFields<Value>>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(Self(TxOp::PutDocs {
            table,
            documents: Documents::new(rows, memory)?,
            valid_from: None,
            valid_to: None,
        }))
    }

    pub fn durable_range(
        relation: RangeRelation,
        basis: TransactionKey,
        scope: PlacedAttemptScope,
        frontier: i64,
        until: Timestamp,
        region: Option<Arc<RangeEvidence>>,
    ) -> Self {
        Self(TxOp::CheckDurableRange {
            relation,
            basis,
            scope,
            frontier,
            until,
            region,
        })
    }

    pub fn retained_bytes(&self, overflow: fn() -> Anomaly) -> Result<usize> {
        Ok(match &self.0 {
            TxOp::FundedControl(control) => control.retained_bytes()?,
            TxOp::FundedDeadline { .. } | TxOp::FundedClockSlot { .. } => 0,
            TxOp::FootprintGrant(op) => op.retained_bytes(),
            TxOp::CheckDurableRange {
                relation, region, ..
            } => {
                relation.name().len() + region.as_ref().map_or(0, |region| region.retained_bytes())
            }
            TxOp::Sql { sql, .. } | TxOp::SqlBytes { sql, .. } => sql.capacity(),
            TxOp::InsertDocs { table, .. }
            | TxOp::PutDocs { table, .. }
            | TxOp::PutArrowDocs { table, .. }
            | TxOp::WriteArrowDocs { table, .. }
            | TxOp::PatchDocs { table, .. }
            | TxOp::DeleteDocs { table, .. }
            | TxOp::EraseDocs { table, .. } => table
                .schema
                .capacity()
                .checked_add(table.table.capacity())
                .ok_or_else(overflow)?,
        })
    }
}

impl From<TxOp> for WriteOperation {
    fn from(operation: TxOp) -> Self {
        Self(operation)
    }
}

impl From<WriteOperation> for TxOp {
    fn from(operation: WriteOperation) -> Self {
        operation.0
    }
}
