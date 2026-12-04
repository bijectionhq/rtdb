use std::sync::Arc;

use rtdb_columnar::{MemoryBudget, OwnedBatch};
use rtdb_tx::{ArrowDocuments, Documents, SqlArguments, TxOp};
use rtdb_types::{LogicalType, Result, StructFields, TableRef, Value};

/// The admitted Arrow arguments of a prepared SQL statement.
#[derive(Clone)]
pub struct BoundSqlArguments(SqlArguments);

impl BoundSqlArguments {
    pub fn from_canonical_row(batch: OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_canonical_arrow_row(batch, memory).map(Self)
    }

    pub fn page(&self) -> &OwnedBatch {
        self.0.single_arrow_page().expect("a bound portal owns one argument page")
    }

    pub fn types(&self) -> &[LogicalType] {
        self.0.types()
    }

    pub fn execution_types(&self) -> impl Iterator<Item = LogicalType> + '_ {
        self.0.execution_types()
    }

    pub(crate) fn into_arguments(self) -> SqlArguments {
        self.0
    }
}

/// A funded batch of documents admitted for a write.
pub struct IngestDocuments(ArrowDocuments);

impl IngestDocuments {
    pub fn from_arrow(batch: &OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        ArrowDocuments::from_ingest_batch(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn from_flight(batch: &OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        match ArrowDocuments::from_batch(batch, memory)? {
            Some(documents) => Ok(Some(Self(documents))),
            None => Self::from_arrow(batch, memory),
        }
    }

    pub fn from_payload(batch: &OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Option<Self>> {
        ArrowDocuments::from_owned_payload(batch, memory).map(|documents| documents.map(Self))
    }

    pub fn coalesce(pages: Vec<Self>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        ArrowDocuments::coalesce_pages(pages.into_iter().map(|page| page.0).collect(), memory).map(Self)
    }

    pub fn row_count(&self) -> usize {
        self.0.row_count()
    }
}

/// A document write prepared by the session for submission.
pub struct PutDocuments(TxOp);

impl PutDocuments {
    pub fn arrow(table: TableRef, documents: IngestDocuments) -> Self {
        Self(TxOp::PutArrowDocs { table, documents: documents.0 })
    }

    pub fn rows(table: TableRef, rows: Vec<StructFields<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self(TxOp::PutDocs {
            table,
            documents: Documents::new(rows, memory)?,
            valid_from: None,
            valid_to: None,
        }))
    }
}

impl From<PutDocuments> for TxOp {
    fn from(write: PutDocuments) -> Self {
        write.0
    }
}
