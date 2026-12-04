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

/// Positional arguments admitted from a protocol upload, retaining every Arrow page through submission.
pub struct UploadedSqlArguments(SqlArguments);

impl UploadedSqlArguments {
    pub fn from_arrow(batch: OwnedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        SqlArguments::from_arrow(batch, memory).map(Self)
    }

    pub fn append(&mut self, next: Self) -> Result<()> {
        self.0.append(next.0)
    }

    pub(crate) fn arguments(&self) -> &SqlArguments {
        &self.0
    }

    pub(crate) fn into_arguments(self) -> SqlArguments {
        self.0
    }
}

impl From<SqlArguments> for UploadedSqlArguments {
    fn from(arguments: SqlArguments) -> Self {
        Self(arguments)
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

#[cfg(test)]
#[test]
fn uploaded_sql_arguments_keep_the_first_page_and_count_every_row() {
    use arrow_array::{Int64Array, RecordBatch};

    let memory = MemoryBudget::new(1 << 20);
    let bind = |value| {
        let batch = RecordBatch::try_from_iter([("argument", Arc::new(Int64Array::from(vec![value])) as arrow_array::ArrayRef)]).unwrap();
        UploadedSqlArguments::from_arrow(OwnedBatch::new(batch, &memory).unwrap(), &memory).unwrap()
    };
    let mut arguments = bind(3);
    arguments.append(bind(7)).unwrap();
    assert_eq!(arguments.arguments().row_count(), 2);
    let first = arguments.arguments().first_arrow_page().unwrap().batch();
    assert_eq!(first.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
}
